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
/// Provides a Roslyn analyzer that ensures message contracts do not reference domain entities or aggregate roots directly or inside collections.
/// </summary>
/// <remarks>
/// Inspects named types implementing <c>IMessage</c> and reports diagnostic <c>ELMSG005</c> when any property type
/// (including array elements and generic type arguments) resides in a <c>Domain</c> namespace or ends with
/// <c>Aggregate</c>, <c>Entity</c>, or <c>AggregateRoot</c>.
/// </remarks>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class DomainBoundaryAnalyzer : DiagnosticAnalyzer
{
    private const string MessageInterfaceName = "EricksonLopez.Messaging.Contracts.IMessage";

    /// <inheritdoc />
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics =>
        ImmutableArray.Create(DiagnosticDescriptors.DomainEntityInMessage);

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

        bool isMessage = namedType.AllInterfaces.Any(i =>
            i.ToDisplayString().Equals(MessageInterfaceName, StringComparison.Ordinal));

        if (!isMessage)
        {
            return;
        }

        foreach (var member in namedType.GetMembers())
        {
            if (member is IPropertySymbol property)
            {
                var visited = new HashSet<ITypeSymbol>(SymbolEqualityComparer.Default);
                var offendingType = FindDomainEntityType(property.Type, visited);
                if (offendingType is not null)
                {
                    var diagnostic = Diagnostic.Create(
                        DiagnosticDescriptors.DomainEntityInMessage,
                        property.Locations[0],
                        namedType.Name,
                        property.Name,
                        offendingType.Name);

                    context.ReportDiagnostic(diagnostic);
                }
            }
        }
    }

    private static ITypeSymbol? FindDomainEntityType(ITypeSymbol typeSymbol, HashSet<ITypeSymbol> visited)
    {
        if (!visited.Add(typeSymbol))
        {
            return null;
        }

        if (typeSymbol is IArrayTypeSymbol arrayType)
        {
            return FindDomainEntityType(arrayType.ElementType, visited);
        }

        if (typeSymbol.TypeKind == TypeKind.Enum || typeSymbol.SpecialType != SpecialType.None)
        {
            return null;
        }

        if (IsDirectDomainEntity(typeSymbol))
        {
            return typeSymbol;
        }

        if (typeSymbol is INamedTypeSymbol named && named.IsGenericType)
        {
            foreach (var arg in named.TypeArguments)
            {
                var nestedMatch = FindDomainEntityType(arg, visited);
                if (nestedMatch is not null)
                {
                    return nestedMatch;
                }
            }
        }

        return null;
    }

    private static bool IsDirectDomainEntity(ITypeSymbol typeSymbol)
    {
        var propTypeName = typeSymbol.Name;
        var propNamespace = typeSymbol.ContainingNamespace?.ToDisplayString();

        bool inDomainNamespace = propNamespace is not null &&
                                 (string.Equals(propNamespace, "Domain", StringComparison.Ordinal) ||
                                  propNamespace.StartsWith("Domain.", StringComparison.Ordinal) ||
                                  propNamespace.EndsWith(".Domain", StringComparison.Ordinal) ||
                                  propNamespace.Contains(".Domain."));

        return inDomainNamespace ||
               propTypeName.EndsWith("Aggregate", StringComparison.Ordinal) ||
               propTypeName.EndsWith("Entity", StringComparison.Ordinal) ||
               propTypeName.EndsWith("AggregateRoot", StringComparison.Ordinal);
    }
}
