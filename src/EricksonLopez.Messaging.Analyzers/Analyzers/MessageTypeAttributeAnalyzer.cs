// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using EricksonLopez.Messaging.Analyzers.Rules;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace EricksonLopez.Messaging.Analyzers.Analyzers;

/// <summary>
/// Provides a Roslyn analyzer that verifies all concrete message implementations declare a valid, non-empty, unique <c>[MessageType]</c> attribute.
/// </summary>
/// <remarks>
/// Inspects non-abstract classes and structs implementing <c>IMessage</c> and reports diagnostic <c>ELMSG002</c>
/// when <c>[MessageType]</c> is missing, empty, contains control characters, or duplicates another message identifier in the assembly.
/// </remarks>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class MessageTypeAttributeAnalyzer : DiagnosticAnalyzer
{
    private const string MessageInterfaceName = "EricksonLopez.Messaging.Contracts.IMessage";
    private const string MessageTypeAttributeName = "EricksonLopez.Messaging.Attributes.MessageTypeAttribute";

    /// <inheritdoc />
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics =>
        ImmutableArray.Create(DiagnosticDescriptors.MissingMessageTypeAttribute);

    /// <inheritdoc />
    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterSymbolAction(AnalyzeNamedType, SymbolKind.NamedType);
    }

    private static void AnalyzeNamedType(SymbolAnalysisContext context)
    {
        var namedType = (INamedTypeSymbol)context.Symbol;

        if (namedType.TypeKind != TypeKind.Class && namedType.TypeKind != TypeKind.Struct)
        {
            return;
        }

        if (namedType.IsAbstract)
        {
            return;
        }

        bool implementsMessage = namedType.AllInterfaces.Any(i =>
            i.ToDisplayString().Equals(MessageInterfaceName, StringComparison.Ordinal));

        if (!implementsMessage)
        {
            return;
        }

        var matchedAttr = namedType.GetAttributes().FirstOrDefault(attr =>
            attr.AttributeClass is { } attrClass &&
            string.Equals(attrClass.ToDisplayString(), MessageTypeAttributeName, StringComparison.Ordinal));

        var location = namedType.Locations[0];

        if (matchedAttr is null || !TryGetValidMessageTypeValue(matchedAttr, out var typeIdentifier))
        {
            context.ReportDiagnostic(Diagnostic.Create(
                DiagnosticDescriptors.MissingMessageTypeAttribute,
                location,
                namedType.Name));
            return;
        }

        if (!string.IsNullOrEmpty(typeIdentifier) &&
            HasEarlierTypeWithSameIdentifier(context.Compilation.Assembly.GlobalNamespace, namedType, typeIdentifier!))
        {
            context.ReportDiagnostic(Diagnostic.Create(
                DiagnosticDescriptors.MissingMessageTypeAttribute,
                location,
                $"{namedType.Name} (duplicate MessageType '{typeIdentifier}')"));
        }
    }

    private static bool TryGetValidMessageTypeValue(AttributeData attr, out string? typeIdentifier)
    {
        typeIdentifier = null;
        if (attr.ConstructorArguments.Length == 0 ||
            attr.ConstructorArguments[0].Value is not string candidateValue ||
            string.IsNullOrWhiteSpace(candidateValue))
        {
            return false;
        }

        foreach (var ch in candidateValue)
        {
            if (char.IsControl(ch))
            {
                return false;
            }
        }

        typeIdentifier = candidateValue;
        return true;
    }

    private static bool HasEarlierTypeWithSameIdentifier(
        INamespaceSymbol rootNamespace,
        INamedTypeSymbol candidate,
        string targetIdentifier)
    {
        var matches = new List<INamedTypeSymbol>();
        CollectMatchingTypes(rootNamespace, targetIdentifier, matches);

        var first = matches
            .OrderBy(t => t.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat), StringComparer.Ordinal)
            .First();

        return !SymbolEqualityComparer.Default.Equals(first, candidate);
    }

    private static void CollectMatchingTypes(
        INamespaceSymbol ns,
        string targetIdentifier,
        List<INamedTypeSymbol> matches)
    {
        foreach (var type in ns.GetTypeMembers())
        {
            InspectTypeAndNested(type, targetIdentifier, matches);
        }

        foreach (var childNs in ns.GetNamespaceMembers())
        {
            CollectMatchingTypes(childNs, targetIdentifier, matches);
        }
    }

    private static void InspectTypeAndNested(
        INamedTypeSymbol type,
        string targetIdentifier,
        List<INamedTypeSymbol> matches)
    {
        if (!type.IsAbstract &&
            (type.TypeKind == TypeKind.Class || type.TypeKind == TypeKind.Struct) &&
            type.AllInterfaces.Any(i => i.ToDisplayString().Equals(MessageInterfaceName, StringComparison.Ordinal)))
        {
            foreach (var attr in type.GetAttributes())
            {
                if (attr.AttributeClass is { } attrClass &&
                    string.Equals(attrClass.ToDisplayString(), MessageTypeAttributeName, StringComparison.Ordinal) &&
                    TryGetValidMessageTypeValue(attr, out var id) &&
                    string.Equals(id, targetIdentifier, StringComparison.Ordinal))
                {
                    matches.Add(type);
                    break;
                }
            }
        }

        foreach (var nested in type.GetTypeMembers())
        {
            InspectTypeAndNested(nested, targetIdentifier, matches);
        }
    }
}
