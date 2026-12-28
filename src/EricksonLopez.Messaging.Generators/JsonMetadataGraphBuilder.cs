// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Globalization;
using System.Linq;
using System.Text;
using EricksonLopez.Messaging.Generators.Models;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace EricksonLopez.Messaging.Generators;

internal static class JsonMetadataGraphBuilder
{
    private const string JsonIgnoreAttrName = "System.Text.Json.Serialization.JsonIgnoreAttribute";
    private const string JsonPropertyNameAttrName = "System.Text.Json.Serialization.JsonPropertyNameAttribute";
    private const string JsonConstructorAttrName = "System.Text.Json.Serialization.JsonConstructorAttribute";
    private const string MetadataServicesPrefix = "global::System.Text.Json.Serialization.Metadata.JsonMetadataServices.";

    private static readonly Dictionary<string, string> BuiltInConverters = new(StringComparer.Ordinal)
    {
        ["string"] = MetadataServicesPrefix + "StringConverter",
        ["bool"] = MetadataServicesPrefix + "BooleanConverter",
        ["byte"] = MetadataServicesPrefix + "ByteConverter",
        ["sbyte"] = MetadataServicesPrefix + "SByteConverter",
        ["short"] = MetadataServicesPrefix + "Int16Converter",
        ["ushort"] = MetadataServicesPrefix + "UInt16Converter",
        ["int"] = MetadataServicesPrefix + "Int32Converter",
        ["uint"] = MetadataServicesPrefix + "UInt32Converter",
        ["long"] = MetadataServicesPrefix + "Int64Converter",
        ["ulong"] = MetadataServicesPrefix + "UInt64Converter",
        ["float"] = MetadataServicesPrefix + "SingleConverter",
        ["double"] = MetadataServicesPrefix + "DoubleConverter",
        ["decimal"] = MetadataServicesPrefix + "DecimalConverter",
        ["char"] = MetadataServicesPrefix + "CharConverter",
        ["object"] = MetadataServicesPrefix + "ObjectConverter",
        ["System.DateTime"] = MetadataServicesPrefix + "DateTimeConverter",
        ["System.Guid"] = MetadataServicesPrefix + "GuidConverter",
        ["System.DateTimeOffset"] = MetadataServicesPrefix + "DateTimeOffsetConverter",
        ["System.TimeSpan"] = MetadataServicesPrefix + "TimeSpanConverter",
        ["System.DateOnly"] = MetadataServicesPrefix + "DateOnlyConverter",
        ["System.TimeOnly"] = MetadataServicesPrefix + "TimeOnlyConverter",
        ["System.Uri"] = MetadataServicesPrefix + "UriConverter",
        ["System.Text.Json.JsonElement"] = MetadataServicesPrefix + "JsonElementConverter"
    };

    public static EquatableArray<JsonTypeGenerationModel> BuildGraph(
        IEnumerable<ITypeSymbol> rootTypes,
        IAssemblySymbol currentAssembly)
    {
        var models = new Dictionary<string, JsonTypeGenerationModel>(StringComparer.Ordinal);
        var usedIdentifiers = new HashSet<string>(StringComparer.Ordinal);
        var visiting = new HashSet<string>(StringComparer.Ordinal);

        var sortedRoots = rootTypes
            .Where(t => t is not null && IsAccessible(t, currentAssembly))
            .GroupBy(t => GetNonNullableDisplayName(t), StringComparer.Ordinal)
            .Select(g => g.First())
            .OrderBy(t => GetNonNullableDisplayName(t), StringComparer.Ordinal)
            .ToList();

        var rootNames = new HashSet<string>(
            sortedRoots.Select(GetNonNullableDisplayName),
            StringComparer.Ordinal);

        foreach (var root in sortedRoots)
        {
            VisitType(root, currentAssembly, rootNames, models, usedIdentifiers, visiting);
        }

        var ordered = models.Values
            .OrderBy(m => m.TypeFullName, StringComparer.Ordinal)
            .ToImmutableArray();

        return new EquatableArray<JsonTypeGenerationModel>(ordered);
    }

    private static void VisitType(
        ITypeSymbol rawSymbol,
        IAssemblySymbol currentAssembly,
        HashSet<string> rootNames,
        Dictionary<string, JsonTypeGenerationModel> models,
        HashSet<string> usedIdentifiers,
        HashSet<string> visiting)
    {
        var symbol = StripNullableReferenceAnnotation(rawSymbol);
        if (!IsAccessible(symbol, currentAssembly))
        {
            return;
        }

        var fullName = GetNonNullableDisplayName(symbol);
        if (models.ContainsKey(fullName) || !visiting.Add(fullName))
        {
            return;
        }

        bool isRoot = rootNames.Contains(fullName);

        try
        {
            string safeId = CreateUniqueSafeIdentifier(fullName, usedIdentifiers);

            if (symbol is IArrayTypeSymbol byteArray && byteArray.ElementType.SpecialType == SpecialType.System_Byte)
            {
                models[fullName] = new JsonTypeGenerationModel(
                    typeFullName: fullName,
                    safeIdentifier: safeId,
                    kind: JsonTypeKindModel.PrimitiveConverter,
                    isValueType: false,
                    converterExpression: "global::System.Text.Json.Serialization.Metadata.JsonMetadataServices.ByteArrayConverter");
                return;
            }

            if (symbol is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullableNamed &&
                nullableNamed.TypeArguments.Length == 1)
            {
                var underlying = nullableNamed.TypeArguments[0];
                VisitType(underlying, currentAssembly, rootNames, models, usedIdentifiers, visiting);
                var underlyingName = GetNonNullableDisplayName(underlying);

                models[fullName] = new JsonTypeGenerationModel(
                    typeFullName: fullName,
                    safeIdentifier: safeId,
                    kind: JsonTypeKindModel.Nullable,
                    isValueType: true,
                    elementTypeFullName: underlyingName);
                return;
            }

            if (TryGetBuiltInConverter(symbol, out var converterExpr))
            {
                models[fullName] = new JsonTypeGenerationModel(
                    typeFullName: fullName,
                    safeIdentifier: safeId,
                    kind: JsonTypeKindModel.PrimitiveConverter,
                    isValueType: symbol.IsValueType,
                    converterExpression: converterExpr);
                return;
            }

            if (symbol.TypeKind == TypeKind.Enum)
            {
                models[fullName] = new JsonTypeGenerationModel(
                    typeFullName: fullName,
                    safeIdentifier: safeId,
                    kind: JsonTypeKindModel.Enum,
                    isValueType: true);
                return;
            }

            if (symbol is IArrayTypeSymbol arraySymbol && arraySymbol.Rank == 1)
            {
                var elem = StripNullableReferenceAnnotation(arraySymbol.ElementType);
                VisitType(elem, currentAssembly, rootNames, models, usedIdentifiers, visiting);
                models[fullName] = new JsonTypeGenerationModel(
                    typeFullName: fullName,
                    safeIdentifier: safeId,
                    kind: JsonTypeKindModel.Array,
                    isValueType: false,
                    elementTypeFullName: GetNonNullableDisplayName(elem));
                return;
            }

            if (symbol is INamedTypeSymbol genericNamed && genericNamed.IsGenericType)
            {
                var defName = genericNamed.ConstructedFrom.ToDisplayString();
                if (genericNamed.TypeArguments.Length == 1)
                {
                    var elem = StripNullableReferenceAnnotation(genericNamed.TypeArguments[0]);
                    var elemName = GetNonNullableDisplayName(elem);

                    JsonTypeKindModel? colKind = defName switch
                    {
                        "System.Collections.Generic.List<T>" => JsonTypeKindModel.List,
                        "System.Collections.Generic.IList<T>" => JsonTypeKindModel.IList,
                        "System.Collections.Generic.ICollection<T>" => JsonTypeKindModel.ICollection,
                        "System.Collections.Generic.HashSet<T>" => JsonTypeKindModel.ISet,
                        "System.Collections.Generic.ISet<T>" => JsonTypeKindModel.ISet,
                        "System.Collections.Generic.IEnumerable<T>" => JsonTypeKindModel.IEnumerable,
                        "System.Collections.Generic.IReadOnlyList<T>" => JsonTypeKindModel.IEnumerable,
                        "System.Collections.Generic.IReadOnlyCollection<T>" => JsonTypeKindModel.IEnumerable,
                        _ => null
                    };

                    if (colKind.HasValue)
                    {
                        VisitType(elem, currentAssembly, rootNames, models, usedIdentifiers, visiting);
                        models[fullName] = new JsonTypeGenerationModel(
                            typeFullName: fullName,
                            safeIdentifier: safeId,
                            kind: colKind.Value,
                            isValueType: false,
                            elementTypeFullName: elemName);
                        return;
                    }
                }
                else if (genericNamed.TypeArguments.Length == 2)
                {
                    var keySym = StripNullableReferenceAnnotation(genericNamed.TypeArguments[0]);
                    var valSym = StripNullableReferenceAnnotation(genericNamed.TypeArguments[1]);
                    var keyName = GetNonNullableDisplayName(keySym);
                    var valName = GetNonNullableDisplayName(valSym);

                    JsonTypeKindModel? dictKind = defName switch
                    {
                        "System.Collections.Generic.Dictionary<TKey, TValue>" => JsonTypeKindModel.Dictionary,
                        "System.Collections.Generic.IDictionary<TKey, TValue>" => JsonTypeKindModel.IDictionary,
                        "System.Collections.Generic.IReadOnlyDictionary<TKey, TValue>" => JsonTypeKindModel.IReadOnlyDictionary,
                        _ => null
                    };

                    if (dictKind.HasValue)
                    {
                        VisitType(keySym, currentAssembly, rootNames, models, usedIdentifiers, visiting);
                        VisitType(valSym, currentAssembly, rootNames, models, usedIdentifiers, visiting);
                        models[fullName] = new JsonTypeGenerationModel(
                            typeFullName: fullName,
                            safeIdentifier: safeId,
                            kind: dictKind.Value,
                            isValueType: false,
                            elementTypeFullName: valName,
                            keyTypeFullName: keyName);
                        return;
                    }
                }
            }

            if (symbol is INamedTypeSymbol objectNamed &&
                objectNamed.SpecialType == SpecialType.None &&
                (objectNamed.TypeKind == TypeKind.Class || objectNamed.TypeKind == TypeKind.Struct) &&
                !objectNamed.IsAbstract)
            {
                var props = CollectSerializableProperties(objectNamed, currentAssembly);
                foreach (var prop in props)
                {
                    VisitType(prop.Symbol.Type, currentAssembly, rootNames, models, usedIdentifiers, visiting);
                }

                SelectConstructor(
                    objectNamed,
                    props,
                    currentAssembly,
                    out bool hasParameterlessCtor,
                    out bool useParameterizedCtor,
                    out var ctorParams,
                    out var ctorParamSymbols);

                foreach (var paramSym in ctorParamSymbols)
                {
                    VisitType(paramSym.Type, currentAssembly, rootNames, models, usedIdentifiers, visiting);
                }

                var propModels = props.Select(p => p.Model).ToImmutableArray();
                models[fullName] = new JsonTypeGenerationModel(
                    typeFullName: fullName,
                    safeIdentifier: safeId,
                    kind: JsonTypeKindModel.Object,
                    isValueType: objectNamed.IsValueType,
                    isRootMessage: isRoot,
                    hasParameterlessCtor: hasParameterlessCtor,
                    useParameterizedCtor: useParameterizedCtor,
                    constructorParameters: new EquatableArray<JsonParameterGenerationModel>(ctorParams),
                    properties: new EquatableArray<JsonPropertyGenerationModel>(propModels));
                return;
            }

            models[fullName] = new JsonTypeGenerationModel(
                typeFullName: fullName,
                safeIdentifier: safeId,
                kind: JsonTypeKindModel.Unsupported,
                isValueType: symbol.IsValueType);
        }
        finally
        {
            visiting.Remove(fullName);
        }
    }

    private static List<(IPropertySymbol Symbol, JsonPropertyGenerationModel Model)> CollectSerializableProperties(
        INamedTypeSymbol typeSymbol,
        IAssemblySymbol currentAssembly)
    {
        var result = new List<(IPropertySymbol, JsonPropertyGenerationModel)>();
        var seenNames = new HashSet<string>(StringComparer.Ordinal);

        for (INamedTypeSymbol? current = typeSymbol;
             current is not null && current.SpecialType != SpecialType.System_Object;
             current = current.BaseType)
        {
            foreach (var member in current.GetMembers().OfType<IPropertySymbol>())
            {
                if (member.IsStatic || member.IsIndexer || !seenNames.Add(member.Name))
                {
                    continue;
                }

                if (HasJsonIgnore(member) || !IsAccessible(member.Type, currentAssembly))
                {
                    continue;
                }

                bool hasPublicGetter = member.GetMethod is not null && IsMemberAccessible(member.GetMethod, currentAssembly);
                if (!hasPublicGetter)
                {
                    continue;
                }

                bool hasPublicNonInitSetter = member.SetMethod is { IsInitOnly: false } setter && IsMemberAccessible(setter, currentAssembly);
                string? explicitJsonName = GetExplicitJsonPropertyName(member);
                string propTypeName = GetNonNullableDisplayName(member.Type);
                bool isNullableType = !member.Type.IsValueType ||
                                      member.Type.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T;

                var model = new JsonPropertyGenerationModel(
                    propertyName: member.Name,
                    explicitJsonName: explicitJsonName,
                    typeFullName: propTypeName,
                    hasPublicNonInitSetter: hasPublicNonInitSetter,
                    isVirtual: member.IsVirtual || member.IsOverride,
                    isGetNullable: isNullableType,
                    isSetNullable: isNullableType);

                result.Add((member, model));
            }
        }

        return result;
    }

    private static void SelectConstructor(
        INamedTypeSymbol typeSymbol,
        List<(IPropertySymbol Symbol, JsonPropertyGenerationModel Model)> props,
        IAssemblySymbol currentAssembly,
        out bool hasParameterlessCtor,
        out bool useParameterizedCtor,
        out ImmutableArray<JsonParameterGenerationModel> ctorParams,
        out List<IParameterSymbol> ctorParamSymbols)
    {
        ctorParamSymbols = new List<IParameterSymbol>();
        var accessibleCtors = typeSymbol.InstanceConstructors
            .Where(c => !c.IsStatic && IsMemberAccessible(c, currentAssembly))
            .ToList();

        // ignore copy constructor on records: Foo(Foo original)
        accessibleCtors = accessibleCtors
            .Where(c => !(c.Parameters.Length == 1 && SymbolEqualityComparer.Default.Equals(c.Parameters[0].Type, typeSymbol)))
            .ToList();

        var explicitJsonCtor = accessibleCtors.FirstOrDefault(HasJsonConstructor);
        bool hasParameterless = typeSymbol.IsValueType || accessibleCtors.Any(c => c.Parameters.Length == 0);
        bool anyInitOrReadOnlyProps = props.Any(p => !p.Model.HasPublicNonInitSetter);

        IMethodSymbol? chosenParameterized = null;
        if (explicitJsonCtor is not null)
        {
            if (explicitJsonCtor.Parameters.Length == 0)
            {
                hasParameterlessCtor = true;
                useParameterizedCtor = false;
                ctorParams = ImmutableArray<JsonParameterGenerationModel>.Empty;
                return;
            }

            chosenParameterized = explicitJsonCtor;
        }
        else if (!hasParameterless || anyInitOrReadOnlyProps)
        {
            chosenParameterized = accessibleCtors
                .Where(c => c.Parameters.Length > 0 && c.Parameters.All(p => IsAccessible(p.Type, currentAssembly)))
                .OrderByDescending(c => CountMatchingProperties(c, props))
                .ThenByDescending(c => c.Parameters.Length)
                .FirstOrDefault();
        }

        if (chosenParameterized is not null && chosenParameterized.Parameters.Length <= 64)
        {
            hasParameterlessCtor = false;
            useParameterizedCtor = true;
            var builder = ImmutableArray.CreateBuilder<JsonParameterGenerationModel>(chosenParameterized.Parameters.Length);

            for (int i = 0; i < chosenParameterized.Parameters.Length; i++)
            {
                var p = chosenParameterized.Parameters[i];
                ctorParamSymbols.Add(p);
                bool isNullable = !p.Type.IsValueType || p.Type.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T;
                bool hasDefault = p.HasExplicitDefaultValue;
                string defaultLiteral = hasDefault ? FormatDefaultValueLiteral(p) : "null";

                builder.Add(new JsonParameterGenerationModel(
                    name: p.Name,
                    typeFullName: GetNonNullableDisplayName(p.Type),
                    position: i,
                    isNullable: isNullable,
                    isValueType: p.Type.IsValueType && p.Type.OriginalDefinition.SpecialType != SpecialType.System_Nullable_T,
                    hasDefaultValue: hasDefault,
                    defaultValueLiteral: defaultLiteral));
            }

            ctorParams = builder.ToImmutable();
            return;
        }

        hasParameterlessCtor = hasParameterless;
        useParameterizedCtor = false;
        ctorParams = ImmutableArray<JsonParameterGenerationModel>.Empty;
    }

    private static int CountMatchingProperties(
        IMethodSymbol ctor,
        List<(IPropertySymbol Symbol, JsonPropertyGenerationModel Model)> props)
    {
        int matches = 0;
        foreach (var param in ctor.Parameters)
        {
            if (props.Any(p => string.Equals(p.Model.PropertyName, param.Name, StringComparison.OrdinalIgnoreCase)))
            {
                matches++;
            }
        }

        return matches;
    }

    private static string FormatDefaultValueLiteral(IParameterSymbol parameter)
    {
        if (!parameter.HasExplicitDefaultValue || parameter.ExplicitDefaultValue is null)
        {
            return parameter.Type.IsValueType && parameter.Type.OriginalDefinition.SpecialType != SpecialType.System_Nullable_T
                ? $"default({GetNonNullableDisplayName(parameter.Type)})"
                : "null";
        }

        var val = parameter.ExplicitDefaultValue;
        if (parameter.Type.TypeKind == TypeKind.Enum)
        {
            return $"({GetNonNullableDisplayName(parameter.Type)}){Convert.ToInt64(val, CultureInfo.InvariantCulture)}";
        }

        return val switch
        {
            string s => SymbolDisplay.FormatLiteral(s, quote: true),
            char c => SymbolDisplay.FormatLiteral(c, quote: true),
            bool b => b ? "true" : "false",
            float f => f.ToString("R", CultureInfo.InvariantCulture) + "f",
            double d => d.ToString("R", CultureInfo.InvariantCulture) + "d",
            decimal m => m.ToString(CultureInfo.InvariantCulture) + "m",
            long l => l.ToString(CultureInfo.InvariantCulture) + "L",
            ulong ul => ul.ToString(CultureInfo.InvariantCulture) + "UL",
            uint ui => ui.ToString(CultureInfo.InvariantCulture) + "U",
            IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
            _ => $"default({GetNonNullableDisplayName(parameter.Type)})"
        };
    }

    private static bool HasJsonIgnore(ISymbol symbol)
    {
        foreach (var attr in symbol.GetAttributes())
        {
            var cls = attr.AttributeClass;
            if (cls is not null && string.Equals(cls.ToDisplayString(), JsonIgnoreAttrName, StringComparison.Ordinal))
            {
                if (attr.NamedArguments.Length == 0)
                {
                    return true;
                }

                foreach (var named in attr.NamedArguments)
                {
                    if (named.Key == "Condition" && named.Value.Value is int cond && cond == 1) // JsonIgnoreCondition.Always == 1
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private static string? GetExplicitJsonPropertyName(IPropertySymbol prop)
    {
        foreach (var attr in prop.GetAttributes())
        {
            var cls = attr.AttributeClass;
            if (cls is not null &&
                string.Equals(cls.ToDisplayString(), JsonPropertyNameAttrName, StringComparison.Ordinal) &&
                attr.ConstructorArguments.Length > 0 &&
                attr.ConstructorArguments[0].Value is string name)
            {
                return name;
            }
        }

        return null;
    }

    private static bool HasJsonConstructor(IMethodSymbol ctor)
    {
        return ctor.GetAttributes().Any(a =>
            a.AttributeClass is { } cls &&
            string.Equals(cls.ToDisplayString(), JsonConstructorAttrName, StringComparison.Ordinal));
    }

    private static bool TryGetBuiltInConverter(ITypeSymbol symbol, out string converterExpression)
    {
        return BuiltInConverters.TryGetValue(symbol.ToDisplayString(), out converterExpression!);
    }

    public static bool IsAccessible(ITypeSymbol? symbol, IAssemblySymbol currentAssembly)
    {
        if (symbol is null || symbol.TypeKind == TypeKind.Error || symbol.TypeKind == TypeKind.TypeParameter)
        {
            return false;
        }

        if (symbol is IArrayTypeSymbol arr)
        {
            return IsAccessible(arr.ElementType, currentAssembly);
        }

        if (symbol.SpecialType != SpecialType.None)
        {
            return true;
        }

        for (ISymbol? current = symbol; current is ITypeSymbol typeSym; current = current.ContainingType)
        {
            if (!IsMemberAccessible(typeSym, currentAssembly))
            {
                return false;
            }
        }

        if (symbol is INamedTypeSymbol named && named.IsGenericType)
        {
            foreach (var arg in named.TypeArguments)
            {
                if (!IsAccessible(arg, currentAssembly))
                {
                    return false;
                }
            }
        }

        return true;
    }

    private static bool IsMemberAccessible(ISymbol member, IAssemblySymbol currentAssembly)
    {
        if (member.DeclaredAccessibility == Accessibility.Public)
        {
            return true;
        }

        if (member.DeclaredAccessibility is Accessibility.Internal or Accessibility.ProtectedOrInternal)
        {
            return SymbolEqualityComparer.Default.Equals(member.ContainingAssembly, currentAssembly) ||
                   (member.ContainingAssembly?.GivesAccessTo(currentAssembly) == true);
        }

        return false;
    }

    private static ITypeSymbol StripNullableReferenceAnnotation(ITypeSymbol symbol)
    {
        if (!symbol.IsValueType && symbol.NullableAnnotation == NullableAnnotation.Annotated)
        {
            return symbol.WithNullableAnnotation(NullableAnnotation.NotAnnotated);
        }

        return symbol;
    }

    public static string GetNonNullableDisplayName(ITypeSymbol symbol)
    {
        return StripNullableReferenceAnnotation(symbol).ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
    }

    internal static string CreateUniqueSafeIdentifier(string fullName, HashSet<string> usedIdentifiers)
    {
        var sb = new StringBuilder(fullName.Length);
        foreach (var ch in fullName)
        {
            sb.Append(char.IsLetterOrDigit(ch) ? ch : '_');
        }

        var baseId = sb.ToString().Trim('_');
        if (string.IsNullOrEmpty(baseId))
        {
            baseId = "Type";
        }

        var candidate = baseId;
        int suffix = 1;
        while (!usedIdentifiers.Add(candidate))
        {
            candidate = $"{baseId}_{suffix++}";
        }

        return candidate;
    }
}
