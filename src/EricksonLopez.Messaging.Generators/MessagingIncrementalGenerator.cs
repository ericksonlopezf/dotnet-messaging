// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Text;
using EricksonLopez.Messaging.Generators.Models;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Text;

namespace EricksonLopez.Messaging.Generators;

/// <summary>
/// Provides an incremental source generator that discovers message contracts, handlers, events, upcasters, and partition keys at compile time
/// and emits zero-reflection Native AOT registration and JSON serialization metadata.
/// </summary>
/// <remarks>
/// Emits <c>GeneratedMessagingExtensions.g.cs</c> containing internal implementations for
/// <c>GeneratedMessagingJsonSerializerContext</c>, <c>GeneratedMessagingPartitionKeyResolver</c>,
/// and <c>GeneratedMessagingServiceCollectionExtensions.AddGeneratedMessagingHandlers</c>.
/// </remarks>
[Generator]
public sealed class MessagingIncrementalGenerator : IIncrementalGenerator
{
    private const string HandlerInterfaceName = "EricksonLopez.Messaging.Contracts.IMessageHandler";
    private const string UpcasterInterfaceName = "EricksonLopez.Messaging.Contracts.IMessageUpcaster";
    private const string MessageInterfaceName = "EricksonLopez.Messaging.Contracts.IMessage";
    private const string EventInterfaceName = "EricksonLopez.Events.Contracts.IEvent";
    private const string MessageTypeAttributeName = "EricksonLopez.Messaging.Attributes.MessageTypeAttribute";
    private const string PartitionKeyAttributeName = "EricksonLopez.Messaging.Attributes.PartitionKeyAttribute";

    private static readonly string[] IgnoredAssemblyPrefixes =
    [
        "System",
        "Microsoft",
        "mscorlib",
        "netstandard",
        "EricksonLopez.Messaging",
        "EricksonLopez.Result",
        "EricksonLopez.Idempotency",
        "EricksonLopez.Events.Contracts",
        "xunit",
        "NSubstitute",
        "AwesomeAssertions",
        "Confluent.",
        "RabbitMQ.",
        "AWSSDK.",
        "Azure.",
        "OpenTelemetry"
    ];

    private static readonly HashSet<SpecialType> InvariantFormattableSpecialTypes =
    [
        SpecialType.System_Int16,
        SpecialType.System_UInt16,
        SpecialType.System_Int32,
        SpecialType.System_UInt32,
        SpecialType.System_Int64,
        SpecialType.System_UInt64,
        SpecialType.System_Byte,
        SpecialType.System_SByte,
        SpecialType.System_Single,
        SpecialType.System_Double,
        SpecialType.System_Decimal
    ];

    internal static bool ShouldSkipReferencedAssembly(string? asmName)
    {
        if (string.IsNullOrEmpty(asmName))
        {
            return true;
        }

        for (int i = 0; i < IgnoredAssemblyPrefixes.Length; i++)
        {
            if (asmName!.StartsWith(IgnoredAssemblyPrefixes[i], StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <inheritdoc />
    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        IncrementalValuesProvider<HandlerDiscoveryInfo> handlerDeclarations = context.SyntaxProvider
            .CreateSyntaxProvider(
                predicate: static (s, _) => IsCandidateHandlerType(s),
                transform: static (ctx, _) => new EquatableArray<HandlerDiscoveryInfo>(GetHandlersInfo(ctx)))
            .SelectMany(static (handlers, _) => handlers.AsImmutableArray());

        IncrementalValueProvider<EquatableArray<HandlerDiscoveryInfo>> collectedHandlers = handlerDeclarations
            .Collect()
            .Select(static (arr, _) => new EquatableArray<HandlerDiscoveryInfo>(arr));

        IncrementalValuesProvider<PartitionKeyInfo> partitionKeyDeclarations = context.SyntaxProvider
            .CreateSyntaxProvider(
                predicate: static (s, _) => IsCandidatePartitionKeyType(s),
                transform: static (ctx, _) => new EquatableArray<PartitionKeyInfo>(GetPartitionKeyInfo(ctx)))
            .SelectMany(static (keys, _) => keys.AsImmutableArray());

        IncrementalValueProvider<EquatableArray<PartitionKeyInfo>> collectedPartitionKeys = partitionKeyDeclarations
            .Collect()
            .Select(static (arr, _) => new EquatableArray<PartitionKeyInfo>(arr));

        IncrementalValuesProvider<string> producerMessageDeclarations = context.SyntaxProvider
            .CreateSyntaxProvider(
                predicate: static (s, _) => IsCandidateMessageType(s),
                transform: static (ctx, _) => new EquatableArray<string>(GetProducerMessagesInfo(ctx)))
            .SelectMany(static (msgs, _) => msgs.AsImmutableArray());

        IncrementalValueProvider<EquatableArray<string>> collectedProducerMessages = producerMessageDeclarations
            .Collect()
            .Select(static (arr, _) => new EquatableArray<string>(arr));

        var localSyntaxState = collectedHandlers
            .Combine(collectedPartitionKeys)
            .Combine(collectedProducerMessages);

        IncrementalValueProvider<(EquatableArray<HandlerDiscoveryInfo> Handlers, EquatableArray<PartitionKeyInfo> PartitionKeys, EquatableArray<JsonTypeGenerationModel> JsonGraph)> semanticState =
            localSyntaxState.Combine(context.CompilationProvider).Select(static (pair, ct) =>
            {
                ct.ThrowIfCancellationRequested();
                var handlers = pair.Left.Left.Left;
                var localPartitionKeys = pair.Left.Left.Right;
                var localProducerMessages = pair.Left.Right;
                var compilation = pair.Right;

                var rootTypeSymbols = new List<ITypeSymbol>();
                var externalPartitionKeys = new List<PartitionKeyInfo>();

                // Resolve local discovered symbols from compilation
                CollectDiscoveredSymbolsFromCompilation(
                    compilation,
                    handlers,
                    localProducerMessages,
                    rootTypeSymbols,
                    externalPartitionKeys,
                    ct);

                var mergedPartitionKeys = localPartitionKeys.AsImmutableArray()
                    .Concat(externalPartitionKeys)
                    .GroupBy(k => k.MessageFullName, StringComparer.Ordinal)
                    .Select(g => g.First())
                    .OrderBy(k => k.MessageFullName, StringComparer.Ordinal)
                    .ToImmutableArray();

                var sortedHandlers = handlers.AsImmutableArray()
                    .Distinct()
                    .OrderBy(h => h.HandlerFullName, StringComparer.Ordinal)
                    .ThenBy(h => h.MessageFullName, StringComparer.Ordinal)
                    .ToImmutableArray();

                var jsonGraph = JsonMetadataGraphBuilder.BuildGraph(rootTypeSymbols, compilation.Assembly);

                return (
                    new EquatableArray<HandlerDiscoveryInfo>(sortedHandlers),
                    new EquatableArray<PartitionKeyInfo>(mergedPartitionKeys),
                    jsonGraph);
            });

        context.RegisterSourceOutput(semanticState, static (spc, state) =>
        {
            EmitGeneratedRegistrations(spc, state.Handlers, state.PartitionKeys, state.JsonGraph);
        });
    }

    private static void CollectDiscoveredSymbolsFromCompilation(
        Compilation compilation,
        EquatableArray<HandlerDiscoveryInfo> handlers,
        EquatableArray<string> localProducerMessages,
        List<ITypeSymbol> rootTypeSymbols,
        List<PartitionKeyInfo> externalPartitionKeys,
        System.Threading.CancellationToken ct)
    {
        var namesToResolve = new HashSet<string>(StringComparer.Ordinal);
        foreach (var h in handlers)
        {
            namesToResolve.Add(StripGlobalPrefix(h.MessageFullName));
        }

        foreach (var m in localProducerMessages)
        {
            namesToResolve.Add(StripGlobalPrefix(m));
        }

        foreach (var metadataName in namesToResolve)
        {
            var resolved = ResolveTypeByDisplayName(compilation, metadataName);
            if (resolved is not null)
            {
                rootTypeSymbols.Add(resolved);
            }
        }

        // Discover public contracts and partition keys from referenced user/contract assemblies (ELM-ADV-011).
        foreach (var refAssembly in compilation.SourceModule.ReferencedAssemblySymbols)
        {
            ct.ThrowIfCancellationRequested();
            if (ShouldSkipReferencedAssembly(refAssembly.Name))
            {
                continue;
            }

            bool referencesMessagingOrEvents = refAssembly.Modules.Any(m =>
                m.ReferencedAssemblies.Any(ra =>
                    ra.Name.Equals("EricksonLopez.Messaging.Abstractions", StringComparison.Ordinal) ||
                    ra.Name.Equals("EricksonLopez.Events.Contracts", StringComparison.Ordinal)));

            if (!referencesMessagingOrEvents)
            {
                continue;
            }

            ScanNamespaceForExternalContracts(refAssembly.GlobalNamespace, compilation.Assembly, rootTypeSymbols, externalPartitionKeys);
        }
    }

    private static void ScanNamespaceForExternalContracts(
        INamespaceSymbol ns,
        IAssemblySymbol currentAssembly,
        List<ITypeSymbol> rootTypeSymbols,
        List<PartitionKeyInfo> externalPartitionKeys)
    {
        foreach (var type in ns.GetTypeMembers())
        {
            ScanNamedTypeForExternalContract(type, currentAssembly, rootTypeSymbols, externalPartitionKeys);
        }

        foreach (var childNs in ns.GetNamespaceMembers())
        {
            ScanNamespaceForExternalContracts(childNs, currentAssembly, rootTypeSymbols, externalPartitionKeys);
        }
    }

    private static void ScanNamedTypeForExternalContract(
        INamedTypeSymbol type,
        IAssemblySymbol currentAssembly,
        List<ITypeSymbol> rootTypeSymbols,
        List<PartitionKeyInfo> externalPartitionKeys)
    {
        if (!type.IsAbstract &&
            !type.IsGenericType &&
            (type.TypeKind == TypeKind.Class || type.TypeKind == TypeKind.Struct) &&
            JsonMetadataGraphBuilder.IsAccessible(type, currentAssembly) &&
            IsMessageOrEventSymbol(type))
        {
            rootTypeSymbols.Add(type);
            var pkInfos = ExtractPartitionKeysFromSymbol(type);
            if (pkInfos.Length > 0)
            {
                externalPartitionKeys.Add(pkInfos[0]);
            }
        }

        foreach (var nested in type.GetTypeMembers())
        {
            ScanNamedTypeForExternalContract(nested, currentAssembly, rootTypeSymbols, externalPartitionKeys);
        }
    }

    internal static ITypeSymbol? ResolveTypeByDisplayName(Compilation compilation, string displayName)
    {
        var direct = compilation.GetTypeByMetadataName(displayName);
        if (direct is not null)
        {
            return direct;
        }

        // Handle nested types where DisplayString uses '.' while CLR metadata uses '+'
        int lastDot = displayName.LastIndexOf('.');
        var current = displayName;
        while (lastDot > 0)
        {
            current = current.Substring(0, lastDot) + "+" + current.Substring(lastDot + 1);
            var nested = compilation.GetTypeByMetadataName(current);
            if (nested is not null)
            {
                return nested;
            }

            lastDot = current.LastIndexOf('.');
        }

        return null;
    }

    internal static string StripGlobalPrefix(string fullName)
    {
        return fullName.StartsWith("global::", StringComparison.Ordinal)
            ? fullName.Substring("global::".Length)
            : fullName;
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S1144:Unused private types or members should be removed", Justification = "Preserved internal helper covered by direct reflection unit tests.")]
    private static bool IsCandidateClass(SyntaxNode node)
    {
        return (node is ClassDeclarationSyntax || (node is RecordDeclarationSyntax && node.IsKind(SyntaxKind.RecordDeclaration))) &&
               node is TypeDeclarationSyntax typeDecl &&
               !typeDecl.Modifiers.Any(SyntaxKind.AbstractKeyword) &&
               typeDecl.BaseList != null &&
               typeDecl.BaseList.Types.Count > 0;
    }

    private static bool IsCandidateHandlerType(SyntaxNode node)
    {
        return (node is ClassDeclarationSyntax || node is RecordDeclarationSyntax || node is StructDeclarationSyntax) &&
               node is TypeDeclarationSyntax typeDecl &&
               !typeDecl.Modifiers.Any(SyntaxKind.AbstractKeyword) &&
               typeDecl.BaseList != null &&
               typeDecl.BaseList.Types.Count > 0;
    }

    private static bool IsCandidateMessageType(SyntaxNode node)
    {
        return (node is ClassDeclarationSyntax || node is RecordDeclarationSyntax || node is StructDeclarationSyntax) &&
               node is TypeDeclarationSyntax typeDecl &&
               !typeDecl.Modifiers.Any(SyntaxKind.AbstractKeyword) &&
               (typeDecl.BaseList != null || typeDecl.AttributeLists.Count > 0);
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S1144:Unused private types or members should be removed", Justification = "Preserved internal helper covered by direct reflection unit tests.")]
    private static bool IsCandidatePartitionKeyClass(SyntaxNode node)
    {
        return (node is ClassDeclarationSyntax || (node is RecordDeclarationSyntax && node.IsKind(SyntaxKind.RecordDeclaration))) &&
               node is TypeDeclarationSyntax typeDecl &&
               typeDecl.Members.OfType<PropertyDeclarationSyntax>().Any(p => p.AttributeLists.Count > 0);
    }

    private static bool IsCandidatePartitionKeyType(SyntaxNode node)
    {
        return node is TypeDeclarationSyntax typeDecl &&
               (node is ClassDeclarationSyntax || node is RecordDeclarationSyntax || node is StructDeclarationSyntax) &&
               (typeDecl.Members.OfType<PropertyDeclarationSyntax>().Any(p => p.AttributeLists.Count > 0) ||
                (typeDecl.ParameterList is { Parameters.Count: > 0 } paramList &&
                 paramList.Parameters.Any(p => p.AttributeLists.Count > 0)));
    }

    private static bool IsMessageOrEventSymbol(INamedTypeSymbol typeSymbol)
    {
        foreach (var iface in typeSymbol.AllInterfaces)
        {
            var display = iface.ToDisplayString();
            if (string.Equals(display, MessageInterfaceName, StringComparison.Ordinal) ||
                string.Equals(display, EventInterfaceName, StringComparison.Ordinal))
            {
                return true;
            }
        }

        foreach (var attr in typeSymbol.GetAttributes())
        {
            var attrClass = attr.AttributeClass;
            if (attrClass != null && string.Equals(attrClass.Name, "MessageTypeAttribute", StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private static ImmutableArray<string> GetProducerMessagesInfo(GeneratorSyntaxContext context)
    {
        var typeDeclaration = (TypeDeclarationSyntax)context.Node;
        if (context.SemanticModel.GetDeclaredSymbol(typeDeclaration) is not INamedTypeSymbol typeSymbol ||
            typeSymbol.IsGenericType)
        {
            return ImmutableArray<string>.Empty;
        }

        var builder = ImmutableArray.CreateBuilder<string>();

        if (IsMessageOrEventSymbol(typeSymbol))
        {
            builder.Add(typeSymbol.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat));
        }

        // Also discover TOldMessage and TNewMessage referenced by IMessageUpcaster<TOld, TNew> implementations.
        foreach (var iface in typeSymbol.AllInterfaces)
        {
            if (iface.IsGenericType &&
                iface.TypeArguments.Length == 2 &&
                iface.ConstructedFrom.ToDisplayString().StartsWith(UpcasterInterfaceName, StringComparison.Ordinal))
            {
                builder.Add(iface.TypeArguments[0].ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat));
                builder.Add(iface.TypeArguments[1].ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat));
            }
        }

        return builder.ToImmutable();
    }

    private static ImmutableArray<HandlerDiscoveryInfo> GetHandlersInfo(GeneratorSyntaxContext context)
    {
        var typeDeclaration = (TypeDeclarationSyntax)context.Node;
        if (context.SemanticModel.GetDeclaredSymbol(typeDeclaration) is not INamedTypeSymbol classSymbol ||
            classSymbol.IsGenericType)
        {
            return ImmutableArray<HandlerDiscoveryInfo>.Empty;
        }

        var builder = ImmutableArray.CreateBuilder<HandlerDiscoveryInfo>();

        foreach (var iface in classSymbol.AllInterfaces)
        {
            if (iface.IsGenericType &&
                iface.ConstructedFrom.ToDisplayString().StartsWith(HandlerInterfaceName, StringComparison.Ordinal))
            {
                var messageTypeSymbol = iface.TypeArguments[0];
                var messageTypeName = SanitizeCommentText(ResolveMessageTypeName(messageTypeSymbol));

                builder.Add(new HandlerDiscoveryInfo(
                    handlerFullName: classSymbol.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
                    messageFullName: messageTypeSymbol.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
                    messageTypeName: messageTypeName,
                    handlerName: classSymbol.Name));
            }
        }

        return builder.ToImmutable();
    }

    private static ImmutableArray<PartitionKeyInfo> GetPartitionKeyInfo(GeneratorSyntaxContext context)
    {
        var typeDeclaration = (TypeDeclarationSyntax)context.Node;
        if (context.SemanticModel.GetDeclaredSymbol(typeDeclaration) is not INamedTypeSymbol classSymbol ||
            classSymbol.IsGenericType)
        {
            return ImmutableArray<PartitionKeyInfo>.Empty;
        }

        return ExtractPartitionKeysFromSymbol(classSymbol);
    }

    private static ImmutableArray<PartitionKeyInfo> ExtractPartitionKeysFromSymbol(INamedTypeSymbol classSymbol)
    {
        var builder = ImmutableArray.CreateBuilder<PartitionKeyInfo>();

        foreach (var member in classSymbol.GetMembers().OfType<IPropertySymbol>())
        {
            if (member.IsStatic || member.GetMethod is null)
            {
                continue;
            }

            if (HasPartitionKeyAttribute(member.GetAttributes()))
            {
                builder.Add(CreatePartitionKeyInfo(classSymbol, member.Name, member.Type));
            }
        }

        return builder.ToImmutable();
    }

    private static bool HasPartitionKeyAttribute(ImmutableArray<AttributeData> attributes)
    {
        foreach (var attr in attributes)
        {
            var cls = attr.AttributeClass;
            if (cls != null && string.Equals(cls.Name, "PartitionKeyAttribute", StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private static PartitionKeyInfo CreatePartitionKeyInfo(INamedTypeSymbol ownerSymbol, string propertyName, ITypeSymbol propType)
    {
        bool isNullableStruct = propType.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T;
        bool isNonNullableValueType = propType.IsValueType && !isNullableStruct;
        string rawDisplay = propType.ToDisplayString();

        bool isGuid = isNonNullableValueType && string.Equals(rawDisplay, "System.Guid", StringComparison.Ordinal);
        bool isNullableGuid = isNullableStruct &&
                              propType is INamedTypeSymbol { TypeArguments.Length: 1 } nt &&
                              string.Equals(nt.TypeArguments[0].ToDisplayString(), "System.Guid", StringComparison.Ordinal);

        bool isInvariantFormattable = isNonNullableValueType && InvariantFormattableSpecialTypes.Contains(propType.SpecialType);

        return new PartitionKeyInfo(
            messageFullName: ownerSymbol.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
            propertyName: propertyName,
            propertyType: propType.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
            isNonNullableValueType: isNonNullableValueType,
            isGuid: isGuid,
            isNullableGuid: isNullableGuid,
            isInvariantFormattableValueType: isInvariantFormattable);
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S1144:Unused private types or members should be removed", Justification = "Internal helper tested via unit tests.")]
    internal static HandlerDiscoveryInfo? GetHandlerInfo(GeneratorSyntaxContext context)
    {
        var handlers = GetHandlersInfo(context);
        return handlers.Length > 0 ? handlers[0] : null;
    }

    private static string ResolveMessageTypeName(ITypeSymbol messageTypeSymbol)
    {
        foreach (var attr in messageTypeSymbol.GetAttributes())
        {
            var attrClass = attr.AttributeClass;
            if (attrClass != null && string.Equals(attrClass.Name, "MessageTypeAttribute", StringComparison.Ordinal))
            {
                if (attr.ConstructorArguments.Length > 0 &&
                    attr.ConstructorArguments[0].Value is string customName)
                {
                    return customName;
                }

                if (attr.ApplicationSyntaxReference?.GetSyntax() is AttributeSyntax attrSyntax &&
                    attrSyntax.ArgumentList?.Arguments.Count > 0 &&
                    attrSyntax.ArgumentList.Arguments[0].Expression is LiteralExpressionSyntax lit)
                {
                    return lit.Token.ValueText;
                }
            }
        }

        return messageTypeSymbol.Name;
    }

    private static string SanitizeCommentText(string value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return string.Empty;
        }

        return value.Replace("\r", " ").Replace("\n", " ");
    }

    private static void EmitGeneratedRegistrations(
        SourceProductionContext context,
        EquatableArray<HandlerDiscoveryInfo> handlers,
        EquatableArray<PartitionKeyInfo> partitionKeys,
        EquatableArray<JsonTypeGenerationModel> jsonGraph)
    {
        var sb = new StringBuilder(4096);
        sb.AppendLine("// <auto-generated/>\n#nullable enable");

        var rootMessageTypes = jsonGraph
            .Where(m => m.IsRootMessage)
            .Select(m => m.TypeFullName)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(m => m, StringComparer.Ordinal)
            .ToList();

        EmitJsonSerializerContext(sb, rootMessageTypes, jsonGraph);
        EmitPartitionKeyResolver(sb, partitionKeys);
        EmitServiceCollectionExtensions(sb, handlers);

        context.AddSource("GeneratedMessagingExtensions.g.cs", SourceText.From(sb.ToString(), Encoding.UTF8));
    }

    private static void EmitJsonSerializerContext(
        StringBuilder sb,
        List<string> rootMessageTypes,
        EquatableArray<JsonTypeGenerationModel> jsonGraph)
    {
        var serializableAttrs = string.Concat(rootMessageTypes.Select(t => $"    [JsonSerializable(typeof({t}))]\n"));
        var resolverBranches = new StringBuilder();
        var factories = new StringBuilder();

        foreach (var model in jsonGraph)
        {
            if (model.Kind == JsonTypeKindModel.Unsupported)
            {
                continue;
            }

            resolverBranches.AppendLine($"            if (type == typeof({model.TypeFullName})) return Create_{model.SafeIdentifier}(options);");
            EmitTypeFactoryMethod(factories, model);
        }

        sb.AppendLine($$"""
namespace EricksonLopez.Messaging.Generated
{
    using System.Text.Json.Serialization;

    [JsonSourceGenerationOptions(
        WriteIndented = false,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
        GenerationMode = JsonSourceGenerationMode.Default)]
{{serializableAttrs}}    internal sealed partial class GeneratedMessagingJsonSerializerContext : JsonSerializerContext, global::System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver
    {
        private static readonly global::System.Text.Json.JsonSerializerOptions DefaultOptions = new()
        {
            DefaultIgnoreCondition = global::System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull,
            PropertyNamingPolicy = global::System.Text.Json.JsonNamingPolicy.CamelCase,
            PropertyNameCaseInsensitive = true,
            WriteIndented = false
        };

        public static GeneratedMessagingJsonSerializerContext Default { get; } = new GeneratedMessagingJsonSerializerContext(new global::System.Text.Json.JsonSerializerOptions(DefaultOptions));

        protected override global::System.Text.Json.JsonSerializerOptions? GeneratedSerializerOptions => DefaultOptions;

        public GeneratedMessagingJsonSerializerContext() : base(null) { }

        public GeneratedMessagingJsonSerializerContext(global::System.Text.Json.JsonSerializerOptions options) : base(options) { }

        public override global::System.Text.Json.Serialization.Metadata.JsonTypeInfo? GetTypeInfo(global::System.Type type)
        {
            Options.TryGetTypeInfo(type, out global::System.Text.Json.Serialization.Metadata.JsonTypeInfo? typeInfo);
            return typeInfo;
        }

        global::System.Text.Json.Serialization.Metadata.JsonTypeInfo? global::System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver.GetTypeInfo(global::System.Type type, global::System.Text.Json.JsonSerializerOptions options)
        {
{{resolverBranches}}            return null;
        }
{{factories}}    }
}
""");
    }

    private static void EmitTypeFactoryMethod(StringBuilder sb, JsonTypeGenerationModel model)
    {
        const string MetaNs = "global::System.Text.Json.Serialization.Metadata";
        string t = model.TypeFullName;
        string id = model.SafeIdentifier;
        string e = model.ElementTypeFullName;
        string k = model.KeyTypeFullName;

        string bodyExpr = model.Kind switch
        {
            JsonTypeKindModel.PrimitiveConverter =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateValueInfo<{t}>(options, {model.ConverterExpression});",
            JsonTypeKindModel.Enum =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateValueInfo<{t}>(options, {MetaNs}.JsonMetadataServices.GetEnumConverter<{t}>(options));",
            JsonTypeKindModel.Nullable =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateValueInfo<{t}>(options, {MetaNs}.JsonMetadataServices.GetNullableConverter<{e}>(options));",
            JsonTypeKindModel.Array =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateArrayInfo<{e}>(options, new {MetaNs}.JsonCollectionInfoValues<{t}>());",
            JsonTypeKindModel.List =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateListInfo<{t}, {e}>(options, new {MetaNs}.JsonCollectionInfoValues<{t}> {{ ObjectCreator = static () => new global::System.Collections.Generic.List<{e}>() }});",
            JsonTypeKindModel.IList =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateIListInfo<{t}, {e}>(options, new {MetaNs}.JsonCollectionInfoValues<{t}> {{ ObjectCreator = static () => new global::System.Collections.Generic.List<{e}>() }});",
            JsonTypeKindModel.ICollection =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateICollectionInfo<{t}, {e}>(options, new {MetaNs}.JsonCollectionInfoValues<{t}> {{ ObjectCreator = static () => new global::System.Collections.Generic.List<{e}>() }});",
            JsonTypeKindModel.ISet =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateISetInfo<{t}, {e}>(options, new {MetaNs}.JsonCollectionInfoValues<{t}> {{ ObjectCreator = static () => new global::System.Collections.Generic.HashSet<{e}>() }});",
            JsonTypeKindModel.IEnumerable =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateIEnumerableInfo<{t}, {e}>(options, new {MetaNs}.JsonCollectionInfoValues<{t}>());",
            JsonTypeKindModel.Dictionary =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateDictionaryInfo<{t}, {k}, {e}>(options, new {MetaNs}.JsonCollectionInfoValues<{t}> {{ ObjectCreator = static () => new global::System.Collections.Generic.Dictionary<{k}, {e}>() }});",
            JsonTypeKindModel.IDictionary =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateIDictionaryInfo<{t}, {k}, {e}>(options, new {MetaNs}.JsonCollectionInfoValues<{t}> {{ ObjectCreator = static () => new global::System.Collections.Generic.Dictionary<{k}, {e}>() }});",
            JsonTypeKindModel.IReadOnlyDictionary =>
                $"var info = {MetaNs}.JsonMetadataServices.CreateIReadOnlyDictionaryInfo<{t}, {k}, {e}>(options, new {MetaNs}.JsonCollectionInfoValues<{t}> {{ ObjectCreator = static () => new global::System.Collections.Generic.Dictionary<{k}, {e}>() }});",
            _ => BuildObjectFactoryBody(model)
        };

        sb.AppendLine($$"""
        private {{MetaNs}}.JsonTypeInfo<{{t}}> Create_{{id}}(global::System.Text.Json.JsonSerializerOptions options)
        {
            {{bodyExpr}}
            info.OriginatingResolver = this;
            return info;
        }
""");

        if (model.Kind == JsonTypeKindModel.Object)
        {
            EmitObjectPropertiesInitializer(sb, model);
            if (model.UseParameterizedCtor)
            {
                EmitObjectCtorParamsInitializer(sb, model);
            }
        }
    }

    private static string BuildObjectFactoryBody(JsonTypeGenerationModel model)
    {
        const string MetaNs = "global::System.Text.Json.Serialization.Metadata";
        string t = model.TypeFullName;
        string id = model.SafeIdentifier;

        string creatorSection;
        if (model.UseParameterizedCtor)
        {
            var argCasts = new List<string>(model.ConstructorParameters.Length);
            foreach (var p in model.ConstructorParameters)
            {
                argCasts.Add(p.IsValueType
                    ? $"args[{p.Position}] is null ? default({p.TypeFullName}) : ({p.TypeFullName})args[{p.Position}]"
                    : $"({p.TypeFullName})args[{p.Position}]!");
            }

            creatorSection = $"ObjectCreator = null, ObjectWithParameterizedConstructorCreator = static args => new {t}({string.Join(", ", argCasts)}), ConstructorParameterMetadataInitializer = InitCtorParams_{id}";
        }
        else if (model.HasParameterlessCtor)
        {
            creatorSection = $"ObjectCreator = static () => new {t}(), ObjectWithParameterizedConstructorCreator = null, ConstructorParameterMetadataInitializer = null";
        }
        else
        {
            creatorSection = "ObjectCreator = null, ObjectWithParameterizedConstructorCreator = null, ConstructorParameterMetadataInitializer = null";
        }

        return $"var objectInfo = new {MetaNs}.JsonObjectInfoValues<{t}> {{ {creatorSection}, PropertyMetadataInitializer = _ => InitProps_{id}(options), ConstructorAttributeProviderFactory = null, SerializeHandler = null }}; var info = {MetaNs}.JsonMetadataServices.CreateObjectInfo<{t}>(options, objectInfo);";
    }

    private static void EmitObjectPropertiesInitializer(StringBuilder sb, JsonTypeGenerationModel model)
    {
        const string MetaNs = "global::System.Text.Json.Serialization.Metadata";
        string t = model.TypeFullName;
        string id = model.SafeIdentifier;

        if (model.Properties.Length == 0)
        {
            sb.AppendLine($"        private static {MetaNs}.JsonPropertyInfo[] InitProps_{id}(global::System.Text.Json.JsonSerializerOptions options) => global::System.Array.Empty<{MetaNs}.JsonPropertyInfo>();");
            return;
        }

        var propsBody = new StringBuilder();
        for (int i = 0; i < model.Properties.Length; i++)
        {
            var p = model.Properties[i];
            string jsonPropNameLiteral = p.ExplicitJsonName is not null
                ? SymbolDisplay.FormatLiteral(p.ExplicitJsonName, quote: true)
                : "null";
            string propNameLiteral = SymbolDisplay.FormatLiteral(p.PropertyName, quote: true);

            string setterExpr;
            if (p.HasPublicNonInitSetter)
            {
                setterExpr = model.IsValueType
                    ? $"static (obj, value) => global::System.Runtime.CompilerServices.Unsafe.Unbox<{t}>(obj).{p.PropertyName} = value!"
                    : $"static (obj, value) => (({t})obj).{p.PropertyName} = value!";
            }
            else
            {
                setterExpr = "null";
            }

            string isVirtualLiteral = p.IsVirtual ? "true" : "false";
            string isGetNullLiteral = p.IsGetNullable ? "true" : "false";
            string isSetNullLiteral = p.IsSetNullable ? "true" : "false";

            propsBody.AppendLine($"            properties[{i}] = {MetaNs}.JsonMetadataServices.CreatePropertyInfo<{p.TypeFullName}>(options, new {MetaNs}.JsonPropertyInfoValues<{p.TypeFullName}> {{ IsProperty = true, IsPublic = true, IsVirtual = {isVirtualLiteral}, DeclaringType = typeof({t}), Converter = null, Getter = static obj => (({t})obj).{p.PropertyName}, Setter = {setterExpr}, IgnoreCondition = null, HasJsonInclude = false, IsExtensionData = false, NumberHandling = null, PropertyName = {propNameLiteral}, JsonPropertyName = {jsonPropNameLiteral}, AttributeProviderFactory = null }}); properties[{i}].IsGetNullable = {isGetNullLiteral}; properties[{i}].IsSetNullable = {isSetNullLiteral};");
        }

        sb.AppendLine($$"""
        private static {{MetaNs}}.JsonPropertyInfo[] InitProps_{{id}}(global::System.Text.Json.JsonSerializerOptions options)
        {
            var properties = new {{MetaNs}}.JsonPropertyInfo[{{model.Properties.Length}}];
{{propsBody}}            return properties;
        }
""");
    }

    private static void EmitObjectCtorParamsInitializer(StringBuilder sb, JsonTypeGenerationModel model)
    {
        const string MetaNs = "global::System.Text.Json.Serialization.Metadata";
        string id = model.SafeIdentifier;
        var items = new StringBuilder();

        foreach (var p in model.ConstructorParameters)
        {
            string nameLiteral = SymbolDisplay.FormatLiteral(p.Name, quote: true);
            string hasDefLiteral = p.HasDefaultValue ? "true" : "false";
            string isNullLiteral = p.IsNullable ? "true" : "false";
            items.AppendLine($"            new() {{ Name = {nameLiteral}, ParameterType = typeof({p.TypeFullName}), Position = {p.Position}, HasDefaultValue = {hasDefLiteral}, DefaultValue = {p.DefaultValueLiteral}, IsNullable = {isNullLiteral} }},");
        }

        sb.AppendLine($$"""
        private static {{MetaNs}}.JsonParameterInfoValues[] InitCtorParams_{{id}}() => new {{MetaNs}}.JsonParameterInfoValues[]
        {
{{items}}        };
""");
    }

    private static void EmitPartitionKeyResolver(StringBuilder sb, EquatableArray<PartitionKeyInfo> partitionKeys)
    {
        var switchBody = new StringBuilder();
        if (partitionKeys.Length > 0)
        {
            switchBody.AppendLine("            switch (message)");
            switchBody.AppendLine("            {");
            for (int index = 0; index < partitionKeys.Length; index++)
            {
                var keyInfo = partitionKeys[index];
                string accessExpr;
                if (keyInfo.IsGuid)
                {
                    accessExpr = $"typedMessage{index}.{keyInfo.PropertyName}.ToString(\"N\")";
                }
                else if (keyInfo.IsNullableGuid)
                {
                    accessExpr = $"typedMessage{index}.{keyInfo.PropertyName}?.ToString(\"N\")";
                }
                else if (keyInfo.IsInvariantFormattableValueType)
                {
                    accessExpr = $"typedMessage{index}.{keyInfo.PropertyName}.ToString(global::System.Globalization.CultureInfo.InvariantCulture)";
                }
                else if (keyInfo.IsNonNullableValueType)
                {
                    accessExpr = $"typedMessage{index}.{keyInfo.PropertyName}.ToString()";
                }
                else
                {
                    accessExpr = $"typedMessage{index}.{keyInfo.PropertyName}?.ToString()";
                }

                switchBody.AppendLine($"                case {keyInfo.MessageFullName} typedMessage{index}:\n                    return {accessExpr};");
            }

            switchBody.Append("            }\n");
        }

        sb.AppendLine($$"""
namespace EricksonLopez.Messaging.Generated
{
    using System;
    using EricksonLopez.Messaging.Contracts;

    internal sealed class GeneratedMessagingPartitionKeyResolver : IPartitionKeyResolver
    {
        public string? Resolve<TMessage>(TMessage message) where TMessage : notnull
        {
{{switchBody}}            return null;
        }
    }
}
""");
    }

    private static void EmitServiceCollectionExtensions(StringBuilder sb, EquatableArray<HandlerDiscoveryInfo> handlers)
    {
        var handlerLines = new StringBuilder();
        foreach (var handler in handlers)
        {
            handlerLines.AppendLine($"            // Handler for message '{handler.MessageTypeName}'\n            services.AddMessageHandler<{handler.MessageFullName}, {handler.HandlerFullName}>();");
        }

        sb.AppendLine($$"""
namespace Microsoft.Extensions.DependencyInjection
{
    using System;
    using EricksonLopez.Messaging.Contracts;

    internal static class GeneratedMessagingServiceCollectionExtensions
    {
        public static IServiceCollection AddGeneratedMessagingHandlers(this IServiceCollection services)
        {
            services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
                EricksonLopez.Messaging.Generated.GeneratedMessagingJsonSerializerContext.Default);
            services.AddSingleton<EricksonLopez.Messaging.Contracts.IPartitionKeyResolver>(
                new EricksonLopez.Messaging.Generated.GeneratedMessagingPartitionKeyResolver());
{{handlerLines}}            return services;
        }
    }
}
""");
    }
}
