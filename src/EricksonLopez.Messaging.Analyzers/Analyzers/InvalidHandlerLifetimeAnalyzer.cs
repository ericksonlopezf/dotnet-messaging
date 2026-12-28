// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Immutable;
using System.Linq;
using EricksonLopez.Messaging.Analyzers.Rules;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace EricksonLopez.Messaging.Analyzers.Analyzers;

/// <summary>
/// Provides a Roslyn analyzer that enforces scoped service lifetime registrations for message handlers.
/// </summary>
/// <remarks>
/// Inspects <c>IServiceCollection</c> registration calls and <c>ServiceDescriptor</c> factory invocations for types
/// implementing <c>IMessageHandler&lt;TMessage&gt;</c>, reporting diagnostic <c>ELMSG004</c> when registered as Singleton or Transient.
/// </remarks>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class InvalidHandlerLifetimeAnalyzer : DiagnosticAnalyzer
{
    private const string HandlerInterfaceName = "EricksonLopez.Messaging.Contracts.IMessageHandler";

    private static readonly string[] ForbiddenExtensionMethodNames =
    [
        "AddSingleton",
        "AddTransient",
        "TryAddSingleton",
        "TryAddTransient",
        "AddKeyedSingleton",
        "AddKeyedTransient",
        "TryAddKeyedSingleton",
        "TryAddKeyedTransient"
    ];

    private static readonly string[] ForbiddenDescriptorFactoryNames =
    [
        "Singleton",
        "Transient",
        "KeyedSingleton",
        "KeyedTransient"
    ];

    /// <inheritdoc />
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics =>
        ImmutableArray.Create(DiagnosticDescriptors.InvalidHandlerLifetime);

    /// <inheritdoc />
    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterSyntaxNodeAction(AnalyzeInvocation, SyntaxKind.InvocationExpression);
    }

    private static void AnalyzeInvocation(SyntaxNodeAnalysisContext context)
    {
        var invocation = (InvocationExpressionSyntax)context.Node;

        string methodName;
        GenericNameSyntax? genericName = null;
        ExpressionSyntax? receiverExpression = null;

        if (invocation.Expression is MemberAccessExpressionSyntax memberAccess)
        {
            methodName = memberAccess.Name.Identifier.Text;
            genericName = memberAccess.Name as GenericNameSyntax;
            receiverExpression = memberAccess.Expression;
        }
        else if (invocation.Expression is GenericNameSyntax directGeneric)
        {
            methodName = directGeneric.Identifier.Text;
            genericName = directGeneric;
        }
        else if (invocation.Expression is SimpleNameSyntax simpleName)
        {
            methodName = simpleName.Identifier.Text;
        }
        else
        {
            return;
        }

        bool isExtensionMatch = ForbiddenExtensionMethodNames.Contains(methodName, StringComparer.Ordinal);
        bool isDescriptorMatch = ForbiddenDescriptorFactoryNames.Contains(methodName, StringComparer.Ordinal) &&
                                 IsServiceDescriptorReceiver(context, receiverExpression);

        if (!isExtensionMatch && !isDescriptorMatch)
        {
            return;
        }

        if (isExtensionMatch && receiverExpression is not null && !IsAllowedServiceCollectionReceiver(context, receiverExpression))
        {
            return;
        }

        if (genericName is not null && CheckGenericArguments(context, genericName))
        {
            return;
        }

        CheckTypeOfArguments(context, invocation);
    }

    private static bool IsServiceDescriptorReceiver(SyntaxNodeAnalysisContext context, ExpressionSyntax? receiver)
    {
        if (receiver is null)
        {
            return false;
        }

        var typeSymbol = context.SemanticModel.GetSymbolInfo(receiver, context.CancellationToken).Symbol as INamedTypeSymbol;
        return typeSymbol is not null &&
               typeSymbol.ToDisplayString().Equals("Microsoft.Extensions.DependencyInjection.ServiceDescriptor", StringComparison.Ordinal);
    }

    private static bool IsAllowedServiceCollectionReceiver(SyntaxNodeAnalysisContext context, ExpressionSyntax receiver)
    {
        var receiverType = context.SemanticModel.GetTypeInfo(receiver, context.CancellationToken).Type;
        if (receiverType is null)
        {
            return false;
        }

        return receiverType.Name == "IServiceCollection" ||
               receiverType.AllInterfaces.Any(i => i.Name == "IServiceCollection");
    }

    private static bool CheckGenericArguments(SyntaxNodeAnalysisContext context, GenericNameSyntax genericName)
    {
        foreach (var typeArg in genericName.TypeArgumentList.Arguments)
        {
            var typeInfo = context.SemanticModel.GetTypeInfo(typeArg, context.CancellationToken);
            if (IsHandlerType(typeInfo.Type))
            {
                var diagnostic = Diagnostic.Create(
                    DiagnosticDescriptors.InvalidHandlerLifetime,
                    typeArg.GetLocation(),
                    typeInfo.Type!.Name);

                context.ReportDiagnostic(diagnostic);
                return true;
            }
        }

        return false;
    }

    private static void CheckTypeOfArguments(SyntaxNodeAnalysisContext context, InvocationExpressionSyntax invocation)
    {
        foreach (var argument in invocation.ArgumentList.Arguments)
        {
            if (argument.Expression is TypeOfExpressionSyntax typeOfExpr)
            {
                var typeInfo = context.SemanticModel.GetTypeInfo(typeOfExpr.Type, context.CancellationToken);
                if (IsHandlerType(typeInfo.Type))
                {
                    var diagnostic = Diagnostic.Create(
                        DiagnosticDescriptors.InvalidHandlerLifetime,
                        typeOfExpr.GetLocation(),
                        typeInfo.Type!.Name);

                    context.ReportDiagnostic(diagnostic);
                    return;
                }
            }
        }
    }

    private static bool IsHandlerType(ITypeSymbol? typeSymbol)
    {
        if (typeSymbol is null)
        {
            return false;
        }

        if (typeSymbol is INamedTypeSymbol named &&
            named.IsGenericType &&
            named.ConstructedFrom.ToDisplayString().StartsWith(HandlerInterfaceName, StringComparison.Ordinal))
        {
            return true;
        }

        return typeSymbol.AllInterfaces.Any(i =>
            i.IsGenericType &&
            i.ConstructedFrom.ToDisplayString().StartsWith(HandlerInterfaceName, StringComparison.Ordinal));
    }
}
