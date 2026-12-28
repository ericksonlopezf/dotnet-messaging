// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Messaging.Tests.Dispatch;

using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Extensions;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.ObjectPool;
using Xunit;

[Trait("Category", "Unit")]
public sealed class MessageContextPoolingAndStructDispatchTests
{
    public sealed record SampleClassMessage(string Data) : IMessage;

    public readonly record struct SampleStructCommand(int Id, double Amount, string Code) : IMessage;

    private sealed class SampleClassHandler : IMessageHandler<SampleClassMessage>
    {
        public static MessageContext? LastCapturedContext { get; set; }

        public ValueTask<Result> HandleAsync(SampleClassMessage message, MessageContext context, CancellationToken cancellationToken = default)
        {
            LastCapturedContext = context;
            context.Items["processed"] = true;
            return ValueTask.FromResult(Result.Success());
        }
    }

    private sealed class SampleStructHandler : IMessageHandler<SampleStructCommand>
    {
        public static SampleStructCommand LastReceivedCommand { get; set; }
        public static int ExecutionCount;

        public ValueTask<Result> HandleAsync(SampleStructCommand message, MessageContext context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref ExecutionCount);
            LastReceivedCommand = message;
            return ValueTask.FromResult(Result.Success());
        }
    }

    private sealed class FailingStructHandler : IMessageHandler<SampleStructCommand>
    {
        public ValueTask<Result> HandleAsync(SampleStructCommand message, MessageContext context, CancellationToken cancellationToken = default)
        {
            return ValueTask.FromResult(Result.Failure(Error.Validation("Struct.Invalid", "Invalid struct command.")));
        }
    }

    [Fact]
    public void MessageContextPooledObjectPolicy_CreateAndReturn_ReusesAndClearsContext()
    {
        var policy = new MessageContextPooledObjectPolicy();
        var context = policy.Create();

        context.Should().NotBeNull();
        context.Initialize(TransportMessageMetadata.Create("test"), new ServiceCollection().BuildServiceProvider(), CancellationToken.None, "payload");
        context.Items["testKey"] = "testValue";

        var returnSuccess = policy.Return(context);
        returnSuccess.Should().BeTrue();

        Action act = () => _ = context.Metadata;
        act.Should().Throw<ObjectDisposedException>();
    }

    [Fact]
    public async Task MessageContextPooling_WhenEnabled_ReusesContextInstances()
    {
        var services = new ServiceCollection();
        services.AddMessaging(options => options.EnableMessageContextPooling(8));
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));
        services.AddMessageHandler<SampleClassMessage, SampleClassHandler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var payload1 = serializer.Serialize(new SampleClassMessage("one"));
        var metadata1 = TransportMessageMetadata.Create("SampleClassMessage");

        SampleClassHandler.LastCapturedContext = null;
        var result1 = await dispatcher.DispatchAsync("SampleClassMessage", payload1, metadata1, sp);
        result1.IsSuccess.Should().BeTrue();
        var capturedContext1 = SampleClassHandler.LastCapturedContext;
        capturedContext1.Should().NotBeNull();

        // After dispatch finishes, capturedContext1 was returned to the pool and reset
        Action actOnDisposed = () => _ = capturedContext1!.Metadata;
        actOnDisposed.Should().Throw<ObjectDisposedException>();

        // Dispatch a second message: should reuse the pooled instance!
        var payload2 = serializer.Serialize(new SampleClassMessage("two"));
        var metadata2 = TransportMessageMetadata.Create("SampleClassMessage");

        var result2 = await dispatcher.DispatchAsync("SampleClassMessage", payload2, metadata2, sp);
        result2.IsSuccess.Should().BeTrue();
        var capturedContext2 = SampleClassHandler.LastCapturedContext;

        object.ReferenceEquals(capturedContext1, capturedContext2).Should().BeTrue();
    }

    [Fact]
    public async Task MessageContextPooling_ConcurrentDispatches_GuaranteesZeroCrosstalk()
    {
        var services = new ServiceCollection();
        services.AddMessaging(options => options.EnableMessageContextPooling(64));
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));

        services.AddScoped<ConcurrentTrackHandler>();
        services.AddSingleton<IHandlerRegistration>(new HandlerRegistration<SampleClassMessage, ConcurrentTrackHandler>("concurrent.class.v1"));

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        const int concurrency = 64;
        var tasks = new Task[concurrency];
        var errors = new ConcurrentBag<string>();

        for (int i = 0; i < concurrency; i++)
        {
            var id = i;
            tasks[i] = Task.Run(async () =>
            {
                using var scope = sp.CreateScope();
                var msg = new SampleClassMessage($"data-{id}");
                var payload = serializer.Serialize(msg);
                var meta = TransportMessageMetadata.Create("concurrent.class.v1", correlationId: $"corr-{id}");

                var res = await dispatcher.DispatchAsync("concurrent.class.v1", payload, meta, scope.ServiceProvider);
                if (res.IsFailure)
                {
                    errors.Add($"Failed dispatch: {res.Error.Description}");
                }
            });
        }

        await Task.WhenAll(tasks);
        errors.Should().BeEmpty();
    }

    private sealed class ConcurrentTrackHandler : IMessageHandler<SampleClassMessage>
    {
        public async ValueTask<Result> HandleAsync(SampleClassMessage message, MessageContext context, CancellationToken cancellationToken = default)
        {
            var expectedSuffix = message.Data.Substring("data-".Length);
            if (!context.Metadata.CorrelationId.EndsWith(expectedSuffix, StringComparison.Ordinal))
            {
                return Result.Failure(Error.Unexpected("Crosstalk", "Metadata does not match payload!"));
            }

            // Simulate small asynchronous operation
            await Task.Yield();

            return Result.Success();
        }
    }

    [Fact]
    public async Task StructMessageDispatch_ZeroBoxing_ExecutesHandlerCorrectly()
    {
        var services = new ServiceCollection();
        services.AddMessaging();
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));
        services.AddMessageHandler<SampleStructCommand, SampleStructHandler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var command = new SampleStructCommand(42, 99.95, "ORD-999");
        var payload = serializer.Serialize(command);
        var metadata = TransportMessageMetadata.Create("SampleStructCommand");

        SampleStructHandler.ExecutionCount = 0;
        SampleStructHandler.LastReceivedCommand = default;

        var result = await dispatcher.DispatchAsync("SampleStructCommand", payload, metadata, sp);

        result.IsSuccess.Should().BeTrue();
        SampleStructHandler.ExecutionCount.Should().Be(1);
        SampleStructHandler.LastReceivedCommand.Id.Should().Be(42);
        SampleStructHandler.LastReceivedCommand.Amount.Should().Be(99.95);
        SampleStructHandler.LastReceivedCommand.Code.Should().Be("ORD-999");
    }

    [Fact]
    public async Task StructMessageDispatch_WhenHandlerFails_ReturnsFailureResult()
    {
        var services = new ServiceCollection();
        services.AddScoped<FailingStructHandler>();
        using var sp = services.BuildServiceProvider();

        var serializer = new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver());
        var dispatcher = new DefaultMessageDispatcher(serializer);
        dispatcher.RegisterHandler<SampleStructCommand, FailingStructHandler>("SampleStructCommand");

        var command = new SampleStructCommand(1, 10.0, "FAIL");
        var payload = serializer.Serialize(command);
        var metadata = TransportMessageMetadata.Create("SampleStructCommand");

        var result = await dispatcher.DispatchAsync("SampleStructCommand", payload, metadata, sp);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be("Struct.Invalid");
    }

    [Fact]
    public void MessageContext_Reset_ThrowsObjectDisposedExceptionOnAllProperties()
    {
        var metadata = TransportMessageMetadata.Create("test.v1");
        var sp = new ServiceCollection().BuildServiceProvider();
        var context = new MessageContext(metadata, sp, CancellationToken.None);

        context.Reset();

        Action actMeta = () => _ = context.Metadata;
        actMeta.Should().Throw<ObjectDisposedException>();

        Action actSp = () => _ = context.ServiceProvider;
        actSp.Should().Throw<ObjectDisposedException>();

        Action actCt = () => _ = context.CancellationToken;
        actCt.Should().Throw<ObjectDisposedException>();

        Action actSetCt = () => context.CancellationToken = CancellationToken.None;
        actSetCt.Should().Throw<ObjectDisposedException>();

        Action actMsg = () => _ = context.Message;
        actMsg.Should().Throw<ObjectDisposedException>();

        Action actSetMsg = () => context.Message = "value";
        actSetMsg.Should().Throw<ObjectDisposedException>();

        Action actItems = () => _ = context.Items;
        actItems.Should().Throw<ObjectDisposedException>();
    }

    [Fact]
    public void MessageContextGeneric_TypedValue_StoresDirectlyWithoutBoxing()
    {
        var metadata = TransportMessageMetadata.Create("struct.test.v1");
        var sp = new ServiceCollection().BuildServiceProvider();
        var context = new MessageContext<SampleStructCommand>();
        context.Initialize(metadata, sp, CancellationToken.None);

        var original = new SampleStructCommand(77, 123.45, "TEST-CODE");
        context.Value = original;

        context.Value.Id.Should().Be(77);
        context.Value.Amount.Should().Be(123.45);
        context.Value.Code.Should().Be("TEST-CODE");

        // Reading Message yields boxed object
        context.Message.Should().Be(original);

        // Setting Message updates Value
        var updated = new SampleStructCommand(88, 543.21, "UPDATED");
        context.Message = updated;
        context.Value.Should().Be(updated);

        // Reset clears Value to default and throws when accessed
        context.Reset();
        Action act = () => _ = context.Message;
        act.Should().Throw<ObjectDisposedException>();
    }

    [Fact]
    public async Task MessageContextPooling_WhenDisabled_AllocatesNewInstanceEachTime()
    {
        var services = new ServiceCollection();
        services.AddMessaging(); // Pooling NOT enabled
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));
        services.AddMessageHandler<SampleClassMessage, SampleClassHandler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var payload1 = serializer.Serialize(new SampleClassMessage("one"));
        var metadata1 = TransportMessageMetadata.Create("SampleClassMessage");

        SampleClassHandler.LastCapturedContext = null;
        await dispatcher.DispatchAsync("SampleClassMessage", payload1, metadata1, sp);
        var ctx1 = SampleClassHandler.LastCapturedContext;
        ctx1.Should().NotBeNull();

        var payload2 = serializer.Serialize(new SampleClassMessage("two"));
        var metadata2 = TransportMessageMetadata.Create("SampleClassMessage");

        SampleClassHandler.LastCapturedContext = null;
        await dispatcher.DispatchAsync("SampleClassMessage", payload2, metadata2, sp);
        var ctx2 = SampleClassHandler.LastCapturedContext;
        ctx2.Should().NotBeNull();

        // Not pooled, so instances must be distinct
        object.ReferenceEquals(ctx1, ctx2).Should().BeFalse();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(-100)]
    public void EnableMessageContextPooling_InvalidCapacity_ThrowsArgumentOutOfRangeException(int capacity)
    {
        var services = new ServiceCollection();
        var builder = new MessagingOptionsBuilder(services);

        Action act = () => builder.EnableMessageContextPooling(capacity);
        act.Should().Throw<ArgumentOutOfRangeException>();
    }
}
