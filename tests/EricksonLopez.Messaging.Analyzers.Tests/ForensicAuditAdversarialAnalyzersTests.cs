// Copyright © Erickson Lopez. MIT License.
using System.Collections.Immutable;
using System.Linq;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Analyzers.Analyzers;
using EricksonLopez.Messaging.Analyzers.Tests.Common;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Xunit;

namespace EricksonLopez.Messaging.Analyzers.Tests;

[Trait("Category", "Adversarial")]
public sealed class ForensicAuditAdversarialAnalyzersTests
{
    private static Task<ImmutableArray<Diagnostic>> GetAnalyzerDiagnosticsAsync(string source, DiagnosticAnalyzer analyzer)
    {
        var compilation = RoslynTestCompilationFactory.CreateCompilation(source);
        return compilation.WithAnalyzers(ImmutableArray.Create(analyzer)).GetAnalyzerDiagnosticsAsync();
    }
    [Fact]
    public async Task ELMSG002_ConcreteClassRecordAndRecordStructWithoutAttribute_ReportsDiagnosticWhileIgnoringAbstractBase()
    {
        const string source = """
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            public abstract record AbstractBaseMessage : IMessage;
            public interface ISubMessage : IMessage { }

            public sealed class MissingClassMsg : IMessage { }
            public sealed record MissingRecordMsg(int Id) : IMessage;
            public readonly record struct MissingRecordStructMsg(int Id) : IMessage;

            [MessageType("valid.struct.v1")]
            public readonly record struct ValidRecordStructMsg(int Id) : IMessage;
            """;

        var diagnostics = await GetAnalyzerDiagnosticsAsync(
            source,
            new MessageTypeAttributeAnalyzer());

        var elmsg002 = diagnostics.Where(d => d.Id == "ELMSG002").ToList();
        elmsg002.Should().HaveCount(3);
    }

    [Fact]
    public async Task ELMSG002_EmptyWhitespaceControlCharOrDuplicateTypeName_ReportsDiagnostic()
    {
        const string source = """
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            [MessageType("   ")]
            public sealed record WhitespaceTypeMsg(int Id) : IMessage;

            [MessageType("bad\nnewline")]
            public sealed record ControlCharTypeMsg(int Id) : IMessage;

            [MessageType("orders.duplicate.v1")]
            public sealed record DuplicateMsgA(int Id) : IMessage;

            [MessageType("orders.duplicate.v1")]
            public sealed record DuplicateMsgB(int Id) : IMessage;
            """;

        var diagnostics = await GetAnalyzerDiagnosticsAsync(
            source,
            new MessageTypeAttributeAnalyzer());

        diagnostics.Where(d => d.Id == "ELMSG002").Should().HaveCountGreaterThanOrEqualTo(3);
    }

    [Fact]
    public async Task ELMSG004_SingletonTransientTryAddAndServiceDescriptor_ReportsDiagnosticWithoutFalsePositives()
    {
        const string source = """
            using System.Threading;
            using System.Threading.Tasks;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;
            using EricksonLopez.Result;
            using Microsoft.Extensions.DependencyInjection;
            using Microsoft.Extensions.DependencyInjection.Extensions;

            [MessageType("orders.v1")]
            public sealed record OrderMsg(int Id) : IMessage;

            public sealed class OrderHandler : IMessageHandler<OrderMsg>
            {
                public ValueTask<EricksonLopez.Result.Result> HandleAsync(OrderMsg message, MessageContext context, CancellationToken cancellationToken = default)
                    => ValueTask.FromResult(EricksonLopez.Result.Result.Success());
            }

            public sealed class RegularService { }

            public static class RegistrationSetup
            {
                public static void Configure(IServiceCollection services)
                {
                    services.AddSingleton<IMessageHandler<OrderMsg>, OrderHandler>();
                    services.AddTransient<IMessageHandler<OrderMsg>, OrderHandler>();
                    services.TryAddSingleton<IMessageHandler<OrderMsg>, OrderHandler>();
                    services.Add(ServiceDescriptor.Singleton<IMessageHandler<OrderMsg>, OrderHandler>());

                    // Valid scoped registration and unrelated singleton must NOT trigger ELMSG004
                    services.AddScoped<IMessageHandler<OrderMsg>, OrderHandler>();
                    services.AddSingleton<RegularService>();
                }
            }
            """;

        var diagnostics = await GetAnalyzerDiagnosticsAsync(
            source,
            new InvalidHandlerLifetimeAnalyzer());

        diagnostics.Where(d => d.Id == "ELMSG004").Should().HaveCount(4);
    }

    [Fact]
    public async Task ELMSG005_DomainEntityInsideCollectionDetected_WhileDomainEnumAndPureDtoAllowed()
    {
        const string source = """
            using System.Collections.Generic;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            namespace MyCompany.Orders.Domain
            {
                public enum OrderStatus { Pending, Confirmed }
                public abstract class Entity { public int Id { get; set; } }
                public sealed class OrderEntity : Entity { }
            }

            namespace MyCompany.Orders.Contracts
            {
                using MyCompany.Orders.Domain;

                public sealed record PureAddressDto(string City, string Country);

                [MessageType("orders.bad.v1")]
                public sealed record BadMessageWithEntityList(IReadOnlyList<OrderEntity> Items) : IMessage;

                [MessageType("orders.good.v1")]
                public sealed record GoodMessageWithEnumAndDto(OrderStatus Status, PureAddressDto Shipping) : IMessage;
            }
            """;

        var diagnostics = await GetAnalyzerDiagnosticsAsync(
            source,
            new DomainBoundaryAnalyzer());

        var elmsg005 = diagnostics.Where(d => d.Id == "ELMSG005").ToList();
        elmsg005.Should().ContainSingle();
    }

    [Fact]
    public async Task ELMSG008_SyncOverAsyncInPrivateHelperAndLambdaDetected_WhileResultStructPropertyAllowed()
    {
        const string source = """
            using System;
            using System.Linq;
            using System.Threading;
            using System.Threading.Tasks;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            [MessageType("orders.async.v1")]
            public sealed record AsyncMsg(int Id) : IMessage;

            public sealed record Wrapper(EricksonLopez.Result.Result Result);

            public sealed class BlockingHandler : IMessageHandler<AsyncMsg>
            {
                public ValueTask<EricksonLopez.Result.Result> HandleAsync(AsyncMsg message, MessageContext context, CancellationToken cancellationToken = default)
                {
                    var wrapper = new Wrapper(EricksonLopez.Result.Result.Success());
                    _ = wrapper.Result; // Must NOT trigger ELMSG008

                    Action badLambda = () =>
                    {
                        Task.Delay(1).Wait();
                        Thread.Sleep(5);
                    };
                    badLambda();
                    HelperBlocking();
                    return ValueTask.FromResult(wrapper.Result);
                }

                private static void HelperBlocking()
                {
                    _ = Task.FromResult(42).GetAwaiter().GetResult();
                    _ = Task.FromResult(42).Result;
                }
            }
            """;

        var diagnostics = await GetAnalyzerDiagnosticsAsync(
            source,
            new HandlerAsyncAnalyzer());

        diagnostics.Where(d => d.Id == "ELMSG008").Should().HaveCount(4);
    }

    [Fact]
    public async Task ELMSG010_ExplicitInterfaceAndPrivateHelperMethods_HandledWithoutFalsePositives()
    {
        const string source = """
            using System.Threading;
            using System.Threading.Tasks;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            [MessageType("orders.ret.v1")]
            public sealed record RetMsg(int Id) : IMessage;

            public sealed class ExplicitValidHandler : IMessageHandler<RetMsg>
            {
                ValueTask<EricksonLopez.Result.Result> IMessageHandler<RetMsg>.HandleAsync(RetMsg message, MessageContext context, CancellationToken cancellationToken)
                {
                    HandleAsync(message.Id);
                    return ValueTask.FromResult(EricksonLopez.Result.Result.Success());
                }

                // Private helper named HandleAsync returning void must NOT trigger ELMSG010
                private static void HandleAsync(int id) { }

                // Public overload returning Task MUST trigger ELMSG010
                public Task HandleAsync(RetMsg message) => Task.CompletedTask;
            }

            // Unrelated non-IMessageHandler class must NOT trigger ELMSG010
            public sealed class MediatorQueryHandler
            {
                public Task<string> HandleAsync(string query) => Task.FromResult(query);
            }
            """;

        var diagnostics = await GetAnalyzerDiagnosticsAsync(
            source,
            new HandlerMustReturnResultAnalyzer());

        diagnostics.Where(d => d.Id == "ELMSG010").Should().ContainSingle();
    }

    [Fact]
    public async Task AllAnalyzers_DescriptorsKeyedLifetimesWaitAllNameOfDomainNamespacesAndNestedDuplicates_KillRemainingMutants()
    {
        // 1) DiagnosticDescriptors exact HelpLinkUri anchors
        EricksonLopez.Messaging.Analyzers.Rules.DiagnosticDescriptors.MissingMessageTypeAttribute.HelpLinkUri.Should().EndWith("#elmsg002");
        EricksonLopez.Messaging.Analyzers.Rules.DiagnosticDescriptors.InvalidHandlerLifetime.HelpLinkUri.Should().EndWith("#elmsg004");
        EricksonLopez.Messaging.Analyzers.Rules.DiagnosticDescriptors.DomainEntityInMessage.HelpLinkUri.Should().EndWith("#elmsg005");
        EricksonLopez.Messaging.Analyzers.Rules.DiagnosticDescriptors.SynchronousBlockingInHandler.HelpLinkUri.Should().EndWith("#elmsg008");
        EricksonLopez.Messaging.Analyzers.Rules.DiagnosticDescriptors.HandlerMustReturnResult.HelpLinkUri.Should().EndWith("#elmsg010");

        // 2) ELMSG002: nested struct duplicate MessageType + non-IMessage class ignored + exact duplicate diagnostic message & valid source locations
        const string elmsg002Nested = """
            using System;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            [AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct)]
            public sealed class OtherMarkerAttribute : Attribute { }

            public static class OuterContainer
            {
                public abstract class AbstractNonMsg { }

                [OtherMarker]
                [MessageType("nested.dup.v1")]
                public sealed record AlphaNestedMsg(int Id) : IMessage;

                [MessageType("nested.dup.v1")]
                public readonly record struct ZetaNestedStructMsg(int Id) : IMessage;
            }
            """;
        var d002 = (await GetAnalyzerDiagnosticsAsync(elmsg002Nested, new MessageTypeAttributeAnalyzer()))
            .Where(d => d.Id == "ELMSG002").ToList();
        d002.Should().ContainSingle();
        d002[0].Location.IsInSource.Should().BeTrue();
        d002[0].GetMessage().Should().Contain("ZetaNestedStructMsg").And.Contain("duplicate MessageType 'nested.dup.v1'");

        // 3) ELMSG004: Keyed lifetimes, fully-qualified ServiceDescriptor, concrete ServiceCollection, custom IServiceCollection, and non-DI AddSingleton false-positive check
        const string elmsg004Keyed = """
            using System;
            using System.Collections;
            using System.Collections.Generic;
            using System.Threading;
            using System.Threading.Tasks;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;
            using Microsoft.Extensions.DependencyInjection;
            using Microsoft.Extensions.DependencyInjection.Extensions;

            [MessageType("keyed.msg.v1")]
            public sealed record KeyedMsg(int Id) : IMessage;

            public sealed class KeyedMsgHandler : IMessageHandler<KeyedMsg>
            {
                public ValueTask<EricksonLopez.Result.Result> HandleAsync(KeyedMsg message, MessageContext context, CancellationToken cancellationToken = default)
                    => ValueTask.FromResult(EricksonLopez.Result.Result.Success());
            }

            public sealed class CustomServiceList : List<ServiceDescriptor>, IServiceCollection { }

            public sealed class NonDiRegistry
            {
                public void AddSingleton<T>() { }
                public void Singleton<T>() { }
            }

            public static class KeyedSetup
            {
                public static void Register(IServiceCollection services, ServiceCollection concrete, CustomServiceList custom, NonDiRegistry nonDi)
                {
                    services.AddKeyedSingleton<IMessageHandler<KeyedMsg>, KeyedMsgHandler>("k1");
                    services.AddKeyedTransient<IMessageHandler<KeyedMsg>, KeyedMsgHandler>("k2");
                    services.TryAddKeyedSingleton<IMessageHandler<KeyedMsg>, KeyedMsgHandler>("k3");
                    services.TryAddKeyedTransient<IMessageHandler<KeyedMsg>, KeyedMsgHandler>("k4");
                    _ = ServiceDescriptor.KeyedSingleton<IMessageHandler<KeyedMsg>, KeyedMsgHandler>("k5");
                    _ = ServiceDescriptor.KeyedTransient<IMessageHandler<KeyedMsg>, KeyedMsgHandler>("k6");
                    _ = Microsoft.Extensions.DependencyInjection.ServiceDescriptor.Singleton<IMessageHandler<KeyedMsg>, KeyedMsgHandler>();
                    concrete.AddSingleton<IMessageHandler<KeyedMsg>, KeyedMsgHandler>();
                    custom.AddTransient<IMessageHandler<KeyedMsg>, KeyedMsgHandler>();

                    // Non-DI receivers MUST NOT trigger ELMSG004
                    nonDi.AddSingleton<KeyedMsgHandler>();
                    nonDi.Singleton<KeyedMsgHandler>();
                }
            }
            """;
        var d004 = (await GetAnalyzerDiagnosticsAsync(elmsg004Keyed, new InvalidHandlerLifetimeAnalyzer()))
            .Where(d => d.Id == "ELMSG004").ToList();
        d004.Should().HaveCount(9);

        // 4) ELMSG005: Domain, Domain.*, *.Domain, *.Domain.*, recursive self-referential DTO (no infinite recursion), and source location
        const string elmsg005Namespaces = """
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            namespace Domain { public sealed class RootDomObj { public int Id { get; set; } } }
            namespace Domain.Sub { public sealed class SubDomObj { public int Id { get; set; } } }
            namespace Corp.Domain { public sealed class TailDomObj { public int Id { get; set; } } }
            namespace Corp.Domain.Sub { public sealed class MidDomObj { public int Id { get; set; } } }

            namespace Contracts
            {
                public sealed class RecursiveSafeNode
                {
                    public RecursiveSafeNode? Next { get; set; }
                }

                [MessageType("dom.ns.v1")]
                public sealed class LeakMsg : IMessage
                {
                    public Domain.RootDomObj A { get; set; } = null!;
                    public Domain.Sub.SubDomObj B { get; set; } = null!;
                    public Corp.Domain.TailDomObj C { get; set; } = null!;
                    public Corp.Domain.Sub.MidDomObj D { get; set; } = null!;
                    public RecursiveSafeNode? SafeGraph { get; set; }
                }
            }
            """;
        var d005 = (await GetAnalyzerDiagnosticsAsync(elmsg005Namespaces, new DomainBoundaryAnalyzer()))
            .Where(d => d.Id == "ELMSG005").ToList();
        d005.Should().HaveCount(4);
        d005.Should().AllSatisfy(d => d.Location.IsInSource.Should().BeTrue());

        // 5) ELMSG008: Task.WaitAll, Task.WaitAny, Thread.Sleep exact formatted messages, and nameof(Task<int>.Result) exemption
        const string elmsg008Extra = """
            using System.Threading;
            using System.Threading.Tasks;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            [MessageType("async.extra.v1")]
            public sealed record AsyncExtraMsg(int Id) : IMessage;

            public sealed class FakeWaiter
            {
                public void WaitAll() { }
                public void Sleep(int ms) { }
            }

            public sealed class AsyncExtraHandler : IMessageHandler<AsyncExtraMsg>
            {
                public ValueTask<EricksonLopez.Result.Result> HandleAsync(AsyncExtraMsg message, MessageContext context, CancellationToken cancellationToken = default)
                {
                    var safeName = nameof(Task<int>.Result);
                    var fake = new FakeWaiter();
                    fake.WaitAll();
                    fake.Sleep(1);

                    Task.WaitAll(Task.CompletedTask);
                    Task.WaitAny(Task.CompletedTask);
                    Thread.Sleep(1);
                    return ValueTask.FromResult(EricksonLopez.Result.Result.Success());
                }
            }
            """;
        var d008 = (await GetAnalyzerDiagnosticsAsync(elmsg008Extra, new HandlerAsyncAnalyzer()))
            .Where(d => d.Id == "ELMSG008").ToList();
        d008.Should().HaveCount(3);
        d008.Select(d => d.GetMessage()).Should().Contain(m => m.Contains("Task.WaitAll()"));
        d008.Select(d => d.GetMessage()).Should().Contain(m => m.Contains("Task.WaitAny()"));
        d008.Select(d => d.GetMessage()).Should().Contain(m => m.Contains("Thread.Sleep()"));
    }

    [Fact]
    public async Task ELMSG005_ArrayOfDomainEntitiesAndCyclicPureDto_ReportsDiagnosticOnlyForArray()
    {
        const string source = """
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            namespace MyCompany.Orders.Domain
            {
                public abstract class Entity { public int Id { get; set; } }
                public sealed class OrderEntity : Entity { }
            }

            namespace MyCompany.Orders.Contracts
            {
                using MyCompany.Orders.Domain;

                public sealed class CyclicNodeDto
                {
                    public string Name { get; set; } = string.Empty;
                    public CyclicNodeDto? Next { get; set; }
                }

                [MessageType("orders.array.bad.v1")]
                public sealed record BadArrayMessage(OrderEntity[] Orders) : IMessage;

                [MessageType("orders.cyclic.good.v1")]
                public sealed record GoodCyclicMessage(CyclicNodeDto Root) : IMessage;
            }
            """;

        var diagnostics = await GetAnalyzerDiagnosticsAsync(source, new DomainBoundaryAnalyzer());
        var elmsg005 = diagnostics.Where(d => d.Id == "ELMSG005").ToList();
        elmsg005.Should().ContainSingle();
    }

    [Fact]
    public async Task ELMSG002_DuplicateMessageTypeOnStructTypesAndAbstractIgnored_ReportsStructDuplicatesOnly()
    {
        const string source = """
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            [MessageType("dup.struct.v1")]
            public abstract record AbstractWithDupId : IMessage;

            [MessageType("dup.struct.v1")]
            public readonly record struct StructMsgA(int Id) : IMessage;

            [MessageType("dup.struct.v1")]
            public struct StructMsgB : IMessage
            {
                public int Id { get; set; }
            }
            """;

        var diagnostics = await GetAnalyzerDiagnosticsAsync(source, new MessageTypeAttributeAnalyzer());
        var elmsg002 = diagnostics.Where(d => d.Id == "ELMSG002").ToList();
        elmsg002.Should().ContainSingle()
            .Which.GetMessage().Should().Contain("StructMsgB");
    }

    [Fact]
    public async Task ELMSG004_ConcreteServiceCollectionImplementation_ReportsDiagnostic()
    {
        const string source = """
            using System.Threading;
            using System.Threading.Tasks;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;
            using Microsoft.Extensions.DependencyInjection;

            [MessageType("orders.concrete.v1")]
            public sealed record ConcreteOrderMsg(int Id) : IMessage;

            public sealed class ConcreteOrderHandler : IMessageHandler<ConcreteOrderMsg>
            {
                public ValueTask<EricksonLopez.Result.Result> HandleAsync(ConcreteOrderMsg message, MessageContext context, CancellationToken cancellationToken = default)
                    => ValueTask.FromResult(EricksonLopez.Result.Result.Success());
            }

            public static class ConcreteSetup
            {
                public static void Configure()
                {
                    var concrete = new ServiceCollection();
                    concrete.AddSingleton<IMessageHandler<ConcreteOrderMsg>, ConcreteOrderHandler>();
                }
            }
            """;

        var diagnostics = await GetAnalyzerDiagnosticsAsync(source, new InvalidHandlerLifetimeAnalyzer());
        diagnostics.Where(d => d.Id == "ELMSG004").Should().ContainSingle();
    }
}
