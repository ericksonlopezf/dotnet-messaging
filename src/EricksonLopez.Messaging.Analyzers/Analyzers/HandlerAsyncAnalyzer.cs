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
/// Provides a Roslyn analyzer that detects synchronous blocking calls in message handlers.
/// </summary>
/// <remarks>
/// Inspects member accesses and invocations inside types implementing <c>IMessageHandler&lt;TMessage&gt;</c>
/// and reports diagnostic <c>ELMSG008</c> on <c>.Result</c>, <c>.Wait()</c>, <c>.GetResult()</c>,
/// <c>Task.WaitAll()</c>, <c>Task.WaitAny()</c>, and <c>Thread.Sleep()</c>.
/// </remarks>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class HandlerAsyncAnalyzer : DiagnosticAnalyzer
{
    private const string HandlerInterfaceName = "EricksonLopez.Messaging.Contracts.IMessageHandler";

    /// <inheritdoc />
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics =>
        ImmutableArray.Create(DiagnosticDescriptors.SynchronousBlockingInHandler);

    /// <inheritdoc />
    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterSyntaxNodeAction(AnalyzeMemberAccess, SyntaxKind.SimpleMemberAccessExpression);
        context.RegisterSyntaxNodeAction(AnalyzeInvocation, SyntaxKind.InvocationExpression);
    }

    private static void AnalyzeMemberAccess(SyntaxNodeAnalysisContext context)
    {
        var memberAccess = (MemberAccessExpressionSyntax)context.Node;
        if (memberAccess.Name.Identifier.Text != "Result")
        {
            return;
        }

        if (IsInsideNameOfExpression(memberAccess))
        {
            return;
        }

        if (!IsInsideMessageHandler(context))
        {
            return;
        }

        var typeName = context.SemanticModel.GetTypeInfo(memberAccess.Expression, context.CancellationToken).Type?.ToDisplayString();
        if (typeName is not null &&
            (typeName.StartsWith("System.Threading.Tasks.Task", StringComparison.Ordinal) ||
             typeName.StartsWith("System.Threading.Tasks.ValueTask", StringComparison.Ordinal)))
        {
            var diagnostic = Diagnostic.Create(
                DiagnosticDescriptors.SynchronousBlockingInHandler,
                memberAccess.GetLocation(),
                GetEnclosingClassName(memberAccess),
                ".Result");

            context.ReportDiagnostic(diagnostic);
        }
    }

    private static bool IsInsideNameOfExpression(SyntaxNode node)
    {
        for (var current = node.Parent; current is not null; current = current.Parent)
        {
            if (current is InvocationExpressionSyntax invocation &&
                invocation.Expression is IdentifierNameSyntax id &&
                id.Identifier.Text == "nameof")
            {
                return true;
            }
        }

        return false;
    }

    private static void AnalyzeInvocation(SyntaxNodeAnalysisContext context)
    {
        var invocation = (InvocationExpressionSyntax)context.Node;
        if (invocation.Expression is not MemberAccessExpressionSyntax memberAccess)
        {
            return;
        }

        var methodName = memberAccess.Name.Identifier.Text;
        if (methodName != "Wait" &&
            methodName != "GetResult" &&
            methodName != "WaitAll" &&
            methodName != "WaitAny" &&
            methodName != "Sleep")
        {
            return;
        }

        if (!IsInsideMessageHandler(context))
        {
            return;
        }

        if (methodName is "WaitAll" or "WaitAny")
        {
            var symbol = context.SemanticModel.GetSymbolInfo(invocation, context.CancellationToken).Symbol as IMethodSymbol;
            var containing = symbol?.ContainingType?.ToDisplayString();
            if (containing is not null && containing.StartsWith("System.Threading.Tasks.Task", StringComparison.Ordinal))
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    DiagnosticDescriptors.SynchronousBlockingInHandler,
                    invocation.GetLocation(),
                    GetEnclosingClassName(invocation),
                    $"Task.{methodName}()"));
            }

            return;
        }

        if (methodName == "Sleep")
        {
            var symbol = context.SemanticModel.GetSymbolInfo(invocation, context.CancellationToken).Symbol as IMethodSymbol;
            var containing = symbol?.ContainingType?.ToDisplayString();
            if (string.Equals(containing, "System.Threading.Thread", StringComparison.Ordinal))
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    DiagnosticDescriptors.SynchronousBlockingInHandler,
                    invocation.GetLocation(),
                    GetEnclosingClassName(invocation),
                    "Thread.Sleep()"));
            }

            return;
        }

        var typeName = context.SemanticModel.GetTypeInfo(memberAccess.Expression, context.CancellationToken).Type?.ToDisplayString();
        if (typeName is not null &&
            (typeName.StartsWith("System.Threading.Tasks.Task", StringComparison.Ordinal) ||
             typeName.StartsWith("System.Runtime.CompilerServices.TaskAwaiter", StringComparison.Ordinal) ||
             typeName.StartsWith("System.Runtime.CompilerServices.ValueTaskAwaiter", StringComparison.Ordinal) ||
             typeName.StartsWith("System.Runtime.CompilerServices.ConfiguredTaskAwaitable", StringComparison.Ordinal) ||
             typeName.StartsWith("System.Runtime.CompilerServices.ConfiguredValueTaskAwaitable", StringComparison.Ordinal)))
        {
            var diagnostic = Diagnostic.Create(
                DiagnosticDescriptors.SynchronousBlockingInHandler,
                invocation.GetLocation(),
                GetEnclosingClassName(invocation),
                $".{methodName}()");

            context.ReportDiagnostic(diagnostic);
        }
    }

    private static bool IsInsideMessageHandler(SyntaxNodeAnalysisContext context)
    {
        var typeDeclaration = context.Node.Ancestors().OfType<TypeDeclarationSyntax>().FirstOrDefault();
        if (typeDeclaration is null)
        {
            return false;
        }

        if (context.SemanticModel.GetDeclaredSymbol(typeDeclaration, context.CancellationToken) is not INamedTypeSymbol typeSymbol)
        {
            return false;
        }

        return typeSymbol.AllInterfaces.Any(i =>
            i.IsGenericType &&
            i.ConstructedFrom.ToDisplayString().StartsWith(HandlerInterfaceName, StringComparison.Ordinal));
    }

    private static string GetEnclosingClassName(SyntaxNode node)
    {
        var typeDeclaration = node.Ancestors().OfType<TypeDeclarationSyntax>().FirstOrDefault();
        return typeDeclaration?.Identifier.Text ?? "Handler";
    }
}
