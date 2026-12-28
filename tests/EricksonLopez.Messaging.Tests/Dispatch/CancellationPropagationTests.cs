// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Tests.Dispatch;

using System;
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
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

[Trait("Category", "Cancellation")]
public class CancellationPropagationTests
{
    [MessageType("cancel.test.v1")]
    public sealed record CancelTestMessage(string Payload) : IMessage;

    public sealed class TokenVerifyingHandler : IMessageHandler<CancelTestMessage>
    {
        public static bool HandlerCalled { get; set; }
        public static bool TokenWasCancelledInHandler { get; set; }
        public static bool ContextTokenMatched { get; set; }

        public static void Reset()
        {
            HandlerCalled = false;
            TokenWasCancelledInHandler = false;
            ContextTokenMatched = false;
        }

        public async ValueTask<Result> HandleAsync(
            CancelTestMessage message,
            MessageContext context,
            CancellationToken cancellationToken = default)
        {
            HandlerCalled = true;
            ContextTokenMatched = (context.CancellationToken == cancellationToken);

            try
            {
                // Simulate work respecting the token
                await Task.Delay(500, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                TokenWasCancelledInHandler = true;
                throw;
            }

            return Result.Success();
        }
    }

    [Fact]
    public async Task PublishAsync_PreCancelledToken_PropagatesCancellationFromTransport()
    {
        // Arrange
        var mockTransport = Substitute.For<IMessageTransport>();
        using var cts = new CancellationTokenSource();
        cts.Cancel(); // Pre-cancel

        mockTransport.PublishRawAsync(
            Arg.Any<string>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<TransportMessageMetadata>(),
            cts.Token)
            .Returns(new ValueTask<Result>(Task.FromException<Result>(new OperationCanceledException(cts.Token))));

        var serializer = Substitute.For<IMessageSerializer>();
        serializer.Serialize(Arg.Any<CancelTestMessage>()).Returns(new byte[] { 1, 2, 3 });

        var publisher = new MessagePublisher(mockTransport, serializer);

        // Act
        Func<Task> act = async () => await publisher.PublishAsync(
            new CancelTestMessage("fail-early"),
            cancellationToken: cts.Token);

        // Assert: Throws OperationCanceledException propagated from transport
        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task DispatchAsync_PreCancelledToken_ThrowsOperationCanceledException()
    {
        // Arrange
        TokenVerifyingHandler.Reset();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddMessaging();

        services.AddMessageHandler<CancelTestMessage, TokenVerifyingHandler>();

        var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var payload = serializer.Serialize(new CancelTestMessage("cancel-now"));
        var metadata = TransportMessageMetadata.Create("cancel.test.v1");

        using var cts = new CancellationTokenSource();
        cts.Cancel(); // Pre-cancel

        using var scope = sp.CreateScope();

        // Act
        Func<Task> act = async () => await dispatcher.DispatchAsync(
            "cancel.test.v1",
            payload,
            metadata,
            scope.ServiceProvider,
            cts.Token);

        // Assert
        await act.Should().ThrowAsync<OperationCanceledException>();
        TokenVerifyingHandler.HandlerCalled.Should().BeFalse();
    }

    [Fact]
    public async Task DispatchAsync_TokenCancelledMidExecution_PropagatesToHandlerAndReturnsCancelledResult()
    {
        // Arrange
        TokenVerifyingHandler.Reset();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddMessaging();

        services.AddMessageHandler<CancelTestMessage, TokenVerifyingHandler>();

        var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var payload = serializer.Serialize(new CancelTestMessage("mid-cancel"));
        var metadata = TransportMessageMetadata.Create("cancel.test.v1");

        using var cts = new CancellationTokenSource();
        using var scope = sp.CreateScope();

        // Cancel token after 50ms (while handler is waiting on 500ms delay)
        cts.CancelAfter(50);

        // Act
        var result = await dispatcher.DispatchAsync(
            "cancel.test.v1",
            payload,
            metadata,
            scope.ServiceProvider,
            cts.Token);

        // Assert: ExceptionHandlingMiddleware catches OperationCanceledException and converts to Messaging.Cancelled
        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be("Messaging.Cancelled");
        TokenVerifyingHandler.HandlerCalled.Should().BeTrue();
        TokenVerifyingHandler.TokenWasCancelledInHandler.Should().BeTrue();
        TokenVerifyingHandler.ContextTokenMatched.Should().BeTrue();
    }

    [Fact]
    public async Task Consumer_StopReceivingAndDrain_CancelsConsumerLoopGracefully()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddMessaging();

        var handler = new TokenVerifyingHandler();
        services.AddSingleton(handler);
        services.AddMessageHandler<CancelTestMessage, TokenVerifyingHandler>();

        var sp = services.BuildServiceProvider();
        var consumer = sp.GetRequiredService<IMessageConsumer>();

        if (consumer is MessageConsumer concreteConsumer)
        {
            concreteConsumer.AddDestination("cancel.test.v1");
        }

        // Act: Start consumer, then stop receiving
        await consumer.StartAsync();

        await consumer.StopReceivingAsync();

        // Drain in-flight
        await consumer.DrainInFlightMessagesAsync();

        // Publishing message after StopReceiving should result in NackRequeue from consumer
        var transport = sp.GetRequiredService<IMessageTransport>();
        var publisher = sp.GetRequiredService<IMessagePublisher>();
        var pubResult = await publisher.PublishAsync(new CancelTestMessage("after-stop"));
        pubResult.IsSuccess.Should().BeTrue();
    }

    [Fact]
    public async Task Transport_PublishRawAsync_WhenChannelFullAndTokenCancelled_AbortsBackpressureWait()
    {
        // Arrange: Capacity of 1 so channel fills immediately
        var options = Options.Create(new InMemoryTransportOptions
        {
            ChannelCapacity = 1,
            FullMode = System.Threading.Channels.BoundedChannelFullMode.Wait
        });

        using var transport = new InMemoryMessageTransport(options: options);

        // Subscribe but hold handler without completing so channel fills
        var holdTcs = new TaskCompletionSource<bool>();
        await transport.SubscribeAsync(
            "full-channel-topic",
            async (_, _, _) =>
            {
                await holdTcs.Task;
                return TransportAckResult.Ack;
            },
            new TransportSubscriptionOptions { MaxConcurrency = 1 });

        var meta = TransportMessageMetadata.Create("full-channel-topic");

        // Message 1: immediately taken by the reader
        await transport.PublishRawAsync("full-channel-topic", new byte[] { 1 }, meta);

        // Message 2: fills the 1-capacity buffer
        await transport.PublishRawAsync("full-channel-topic", new byte[] { 2 }, meta);

        // Message 3: channel is full, will wait on backpressure
        using var cts = new CancellationTokenSource();
        cts.CancelAfter(50); // Cancel while waiting for buffer space

        // Act
        Func<Task> act = async () => await transport.PublishRawAsync(
            "full-channel-topic",
            new byte[] { 3 },
            meta,
            cts.Token);

        // Assert: Throws OperationCanceledException instead of blocking indefinitely
        await act.Should().ThrowAsync<OperationCanceledException>();

        holdTcs.TrySetResult(true);
        await transport.DisposeAsync();
    }
}
