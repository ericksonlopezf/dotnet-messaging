// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Tests.Chaos;

using System;
using System.Collections.Concurrent;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.InMemory;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

[Collection("NonParallelStressCollection")]
[Trait("Category", "Chaos")]
public class AdvancedFaultInjectionAndChaosTests
{
    [MessageType("chaos.payload.v1")]
    public sealed record ValidPayloadMessage(string Content) : IMessage;

    public sealed class ValidPayloadHandler : IMessageHandler<ValidPayloadMessage>
    {
        public static readonly ConcurrentBag<string> Received = new();

        public ValueTask<Result> HandleAsync(
            ValidPayloadMessage message,
            MessageContext context,
            CancellationToken cancellationToken = default)
        {
            Received.Add(message.Content);
            return ValueTask.FromResult(Result.Success());
        }
    }

    [Fact]
    public async Task FaultInjection_CorruptedJsonPayload_ReturnsDeserializationFailure()
    {
        // Arrange
        ValidPayloadHandler.Received.Clear();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddMessaging();
        services.AddMessageHandler<ValidPayloadMessage, ValidPayloadHandler>();

        var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();

        var corruptedBytes = Encoding.UTF8.GetBytes("{ broken: json [ unclosed-array");
        var metadata = TransportMessageMetadata.Create("chaos.payload.v1");

        using var scope = sp.CreateScope();

        // Act
        var result = await dispatcher.DispatchAsync(
            "chaos.payload.v1",
            corruptedBytes,
            metadata,
            scope.ServiceProvider,
            CancellationToken.None);

        // Assert: Deserialization failure caught cleanly and returned as functional Result
        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be("Messaging.DeserializationFailed");
        ValidPayloadHandler.Received.Should().BeEmpty();
    }

    [Fact]
    public async Task FaultInjection_UnregisteredMessageType_ReturnsHandlerNotFoundFailure()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddMessaging();

        var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();

        var validPayload = Encoding.UTF8.GetBytes("{\"Content\":\"hello\"}");
        var metadata = TransportMessageMetadata.Create("nonexistent.type.v999");

        using var scope = sp.CreateScope();

        // Act
        var result = await dispatcher.DispatchAsync(
            "nonexistent.type.v999",
            validPayload,
            metadata,
            scope.ServiceProvider,
            CancellationToken.None);

        // Assert
        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be("Messaging.HandlerNotFound");
    }

    [Fact]
    public async Task FaultInjection_PoisonMessage_RoutesToDeadLetterQueueAndAcksWithDeadLetter()
    {
        // Arrange
        var mockDlq = Substitute.For<IDeadLetterQueue>();
        mockDlq.ForwardRawToDeadLetterAsync(
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<DeadLetterReason>(),
            Arg.Any<TransportMessageMetadata>(),
            Arg.Any<CancellationToken>())
            .Returns(new ValueTask<Result>(Result.Success()));

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddSingleton(mockDlq);
        services.AddMessaging();
        services.AddMessageHandler<ValidPayloadMessage, ValidPayloadHandler>();

        var sp = services.BuildServiceProvider();
        var consumer = sp.GetRequiredService<IMessageConsumer>();

        if (consumer is MessageConsumer concreteConsumer)
        {
            concreteConsumer.AddDestination("chaos.payload.v1");
        }
        await consumer.StartAsync(CancellationToken.None);

        // Act: Publish invalid/poison bytes directly to transport
        var transport = sp.GetRequiredService<IMessageTransport>();
        var poisonBytes = Encoding.UTF8.GetBytes("!!!NOT_JSON!!!");
        var meta = TransportMessageMetadata.Create("chaos.payload.v1");

        await transport.PublishRawAsync("chaos.payload.v1", poisonBytes, meta, CancellationToken.None);

        // Give consumer loop time to receive, detect error, and forward to DLQ
        await Task.Delay(200, CancellationToken.None);

        // Assert: DLQ was invoked with the deserialization failure reason
        await mockDlq.Received(1).ForwardRawToDeadLetterAsync(
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Is<DeadLetterReason>(r => r.ReasonCode == "Messaging.DeserializationFailed"),
            Arg.Is<TransportMessageMetadata>(m => m.MessageType == "chaos.payload.v1"),
            Arg.Any<CancellationToken>());

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync(CancellationToken.None);
    }

    [Fact]
    public async Task FaultInjection_FailingDeadLetterQueue_FallsBackGracefullyWithoutCrashingConsumer()
    {
        // Arrange: DLQ throws an unexpected exception during routing
        var mockDlq = Substitute.For<IDeadLetterQueue>();
        mockDlq.ForwardRawToDeadLetterAsync(
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<DeadLetterReason>(),
            Arg.Any<TransportMessageMetadata>(),
            Arg.Any<CancellationToken>())
            .Returns<ValueTask<Result>>(_ => throw new InvalidOperationException("DLQ storage cluster offline"));

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddSingleton(mockDlq);
        services.AddMessaging();
        services.AddMessageHandler<ValidPayloadMessage, ValidPayloadHandler>();

        var sp = services.BuildServiceProvider();
        var consumer = sp.GetRequiredService<IMessageConsumer>();

        if (consumer is MessageConsumer concreteConsumer)
        {
            concreteConsumer.AddDestination("chaos.payload.v1");
        }
        await consumer.StartAsync(CancellationToken.None);

        // Act: Publish corrupted message to trigger DLQ call
        var transport = sp.GetRequiredService<IMessageTransport>();
        var poisonBytes = Encoding.UTF8.GetBytes("GARBAGE_PAYLOAD");
        var meta = TransportMessageMetadata.Create("chaos.payload.v1");

        await transport.PublishRawAsync("chaos.payload.v1", poisonBytes, meta, CancellationToken.None);

        await Task.Delay(200, CancellationToken.None);

        // Subsequent valid message must still be processed normally despite previous DLQ explosion
        var publisher = sp.GetRequiredService<IMessagePublisher>();
        var validResult = await publisher.PublishAsync(new ValidPayloadMessage("after-dlq-crash"), cancellationToken: CancellationToken.None);
        validResult.IsSuccess.Should().BeTrue();

        await Task.Delay(200, CancellationToken.None);

        // Assert: Valid message was received by handler, proving consumer did not crash
        ValidPayloadHandler.Received.Should().Contain("after-dlq-crash");

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync(CancellationToken.None);
    }

    public sealed class ChaosFaultInjectionMiddleware : IMessageMiddleware
    {
        public static volatile int FailCount;
        public static volatile int SuccessCount;

        public async ValueTask<Result> InvokeAsync(
            MessageContext context,
            MessageExecutionDelegate next,
            CancellationToken cancellationToken)
        {
            if (context.Metadata.Headers?.ContainsKey("X-Inject-Fault") == true)
            {
                Interlocked.Increment(ref FailCount);
                throw new InvalidOperationException("Chaos fault injected into pipeline");
            }

            Interlocked.Increment(ref SuccessCount);
            return await next(context, cancellationToken).ConfigureAwait(false);
        }
    }

    [Fact]
    public async Task FaultInjection_TransientMiddlewareException_CaughtBySafetyMiddlewareAndReturnsFailure()
    {
        // Arrange
        ChaosFaultInjectionMiddleware.FailCount = 0;
        ChaosFaultInjectionMiddleware.SuccessCount = 0;

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddMessaging(builder =>
        {
            builder.AddMiddleware<ChaosFaultInjectionMiddleware>();
        });
        services.AddMessageHandler<ValidPayloadMessage, ValidPayloadHandler>();

        var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var payload = serializer.Serialize(new ValidPayloadMessage("middleware-test"));

        // 1. Injected fault message
        var faultHeaders = new System.Collections.Generic.Dictionary<string, string> { { "X-Inject-Fault", "true" } };
        var faultMetadata = TransportMessageMetadata.Create("chaos.payload.v1", headers: faultHeaders);

        using var scope1 = sp.CreateScope();
        var faultResult = await dispatcher.DispatchAsync(
            "chaos.payload.v1",
            payload,
            faultMetadata,
            scope1.ServiceProvider,
            CancellationToken.None);

        // Assert: ExceptionHandlingMiddleware caught the exception and converted to UnhandledException
        faultResult.IsFailure.Should().BeTrue();
        faultResult.Error.Code.Should().Be("Messaging.UnhandledException");
        faultResult.Error.Description.Should().Contain("Chaos fault injected");
        ChaosFaultInjectionMiddleware.FailCount.Should().Be(1);

        // 2. Normal message without injected fault
        var normalMetadata = TransportMessageMetadata.Create("chaos.payload.v1");
        using var scope2 = sp.CreateScope();
        var normalResult = await dispatcher.DispatchAsync(
            "chaos.payload.v1",
            payload,
            normalMetadata,
            scope2.ServiceProvider,
            CancellationToken.None);

        normalResult.IsSuccess.Should().BeTrue();
        ChaosFaultInjectionMiddleware.SuccessCount.Should().Be(1);
    }

    [Fact]
    public async Task FaultInjection_ContinuousChaosUnderConcurrentLoad_MaintainsChannelIntegrityAndRecovers()
    {
        // Arrange
        var mockDlq = Substitute.For<IDeadLetterQueue>();
        mockDlq.ForwardRawToDeadLetterAsync(
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<DeadLetterReason>(),
            Arg.Any<TransportMessageMetadata>(),
            Arg.Any<CancellationToken>())
            .Returns(new ValueTask<Result>(Result.Success()));

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddSingleton(mockDlq);
        services.AddMessaging();
        services.AddMessageHandler<ValidPayloadMessage, ValidPayloadHandler>();

        var sp = services.BuildServiceProvider();
        var consumer = sp.GetRequiredService<IMessageConsumer>();

        if (consumer is MessageConsumer concreteConsumer)
        {
            concreteConsumer.AddDestination("chaos.payload.v1");
        }
        await consumer.StartAsync(CancellationToken.None);

        var transport = sp.GetRequiredService<IMessageTransport>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        int totalMessages = 200;
        int expectedValid = 0;
        int expectedPoison = 0;

        // Act: Concurrently blast transport with a mix of valid and corrupted payloads
        await Parallel.ForAsync(0, totalMessages, new ParallelOptions { MaxDegreeOfParallelism = 8 }, async (i, ct) =>
        {
            if (i % 4 == 0)
            {
                // Poison message
                Interlocked.Increment(ref expectedPoison);
                var badBytes = Encoding.UTF8.GetBytes("{ corrupted: [ " + i);
                var meta = TransportMessageMetadata.Create("chaos.payload.v1", partitionKey: $"pk-{i % 10}");
                await transport.PublishRawAsync("chaos.payload.v1", badBytes, meta, ct);
            }
            else
            {
                // Valid message
                Interlocked.Increment(ref expectedValid);
                var goodBytes = serializer.Serialize(new ValidPayloadMessage($"concurrent-{i}"));
                var meta = TransportMessageMetadata.Create("chaos.payload.v1", partitionKey: $"pk-{i % 10}");
                await transport.PublishRawAsync("chaos.payload.v1", goodBytes, meta, ct);
            }
        });

        // Drain consumer
        await Task.Delay(500, CancellationToken.None);
        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync(CancellationToken.None);

        // Assert: DLQ received exactly expectedPoison frames
        await mockDlq.Received(expectedPoison).ForwardRawToDeadLetterAsync(
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Is<DeadLetterReason>(r => r.ReasonCode == "Messaging.DeserializationFailed"),
            Arg.Any<TransportMessageMetadata>(),
            Arg.Any<CancellationToken>());
    }
}
