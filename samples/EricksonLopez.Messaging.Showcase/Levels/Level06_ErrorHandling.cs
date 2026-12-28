// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Showcase.Levels;

using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Handlers;
using EricksonLopez.Messaging.Showcase.Support;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

public sealed class Level06_ErrorHandling : ILevel
{
    public int LevelNumber => 6;
    public string Title => "Error Handling, Retries & Dead-Letter Queue";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L6 — Error Handling");

        using var app = ShowcasePrinter.BuildMinimalHost(
            s => s.AddMessageHandler<ValidateCustomerMessage, ValidateCustomerHandler>()
                  .AddMessageHandler<PingMessage, PingHandler>()
        );
        await app.StartAsync();
        var publisher = app.Services.GetRequiredService<IMessagePublisher>();

        var invalidMsg = new ValidateCustomerMessage(Guid.Empty, "");
        var r1 = await publisher.PublishAsync(invalidMsg);
        ShowcasePrinter.PrintResult("L6-A Functional validation failure", r1);

        var retry = new RetryMiddleware(
            maxRetries: 3,
            initialDelay: TimeSpan.FromMilliseconds(50),
            timeProvider: TimeProvider.System);

        var retryViaOptions = new RetryMiddleware(new RetryOptions
        {
            MaxRetries = 2,
            InitialDelay = TimeSpan.FromMilliseconds(75),
            MaxDelay = TimeSpan.FromSeconds(15),
            ShouldRetry = err => err.Code != "Customer.InvalidData",
            TimeProvider = TimeProvider.System
        });
        Console.WriteLine($"[L6-B] RetryMiddleware(RetryOptions) MaxDelay={retryViaOptions.GetType().Name}");
        Console.WriteLine($"[L6-B] RetryOptions.ShouldRetry — predicate set to skip validation errors.");

        var retryContext = new MessageContext(
            TransportMessageMetadata.Create("ping.v1"),
            app.Services,
            CancellationToken.None)
        { Message = new PingMessage("retry-test") };

        var callCount = 0;
        var retryResult = await retry.InvokeAsync(
            retryContext,
            (ctx, ct) =>
            {
                callCount++;
                return callCount < 3
                    ? ValueTask.FromResult(Result.Failure(Error.Failure("test.retry", "Transient error")))
                    : ValueTask.FromResult(Result.Success());
            },
            CancellationToken.None);

        Console.WriteLine($"[L6-B] RetryMiddleware attempts: {callCount}, success: {retryResult.IsSuccess}");

        var cbOptions = new CircuitBreakerOptions
        {
            FailureThreshold = 2,
            BreakDuration = TimeSpan.FromSeconds(1),
            SamplingDuration = TimeSpan.FromSeconds(10),
            TimeProvider = TimeProvider.System,
            FailureFilter = err => err.Code != "Customer.InvalidData"
        };

        var cbMiddleware = new CircuitBreakerMiddleware(cbOptions);

        for (int i = 0; i < 2; i++)
        {
            var cbCtx = new MessageContext(
                TransportMessageMetadata.Create("ping.v1"),
                app.Services,
                CancellationToken.None)
            { Message = new PingMessage("cb-test") };

            await cbMiddleware.InvokeAsync(
                cbCtx,
                (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("test.cb", "handler failed"))),
                CancellationToken.None);
        }

        var cbOpenCtx = new MessageContext(
            TransportMessageMetadata.Create("ping.v1"),
            app.Services,
            CancellationToken.None)
        { Message = new PingMessage("cb-open-test") };

        var cbOpenResult = await cbMiddleware.InvokeAsync(
            cbOpenCtx,
            (_, _) => ValueTask.FromResult(Result.Success()),
            CancellationToken.None);

        Console.WriteLine($"[L6-C] CircuitBreaker open result.IsFailure: {cbOpenResult.IsFailure}");
        Console.WriteLine($"[L6-C] Error code: {cbOpenResult.Error.Code}");

        // Exercise HandlerTimeoutMiddleware (both constructors), ExceptionHandlingMiddleware, LoggingMiddleware, TracingMiddleware, and SecretRedactor
        var timeoutMw = new HandlerTimeoutMiddleware(new HandlerTimeoutOptions
        {
            Timeout = TimeSpan.FromSeconds(2),
            TimeProvider = TimeProvider.System
        });
        var timeoutMwOpts = new HandlerTimeoutMiddleware(Options.Create(new HandlerTimeoutOptions
        {
            Timeout = TimeSpan.FromSeconds(3),
            TimeProvider = TimeProvider.System
        }));
        var exceptionMw = new ExceptionHandlingMiddleware();
        var loggingMw = new LoggingMiddleware();
        var tracingMw = new TracingMiddleware();
        var mwPipeline = new MiddlewarePipeline(new IMessageMiddleware[] { tracingMw, loggingMw, exceptionMw, timeoutMw, timeoutMwOpts });
        var mwResult = await mwPipeline.ExecuteAsync(
            cbOpenCtx,
            (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("Transient.Fail", "amqp://user:s3cr3t@localhost:5672"))),
            CancellationToken.None);
        var redacted = SecretRedactor.Sanitize(mwResult.Error.Description);
        Console.WriteLine($"[L6-C2] Redacted error description: {redacted}");

        Console.WriteLine($"[L6-D] TransportAckResult.Ack        = {(int)TransportAckResult.Ack}");
        Console.WriteLine($"[L6-D] TransportAckResult.NackRequeue = {(int)TransportAckResult.NackRequeue}");
        Console.WriteLine($"[L6-D] TransportAckResult.DeadLetter  = {(int)TransportAckResult.DeadLetter}");

        var dlReason = DeadLetterReason.FromException(
            reasonCode: "MAX_RETRIES_EXCEEDED",
            description: "Handler failed after maximum retry attempts.",
            exception: new InvalidOperationException("simulated failure"));

        Console.WriteLine($"[L6-E] DeadLetterReason.ReasonCode    : {dlReason.ReasonCode}");
        Console.WriteLine($"[L6-E] DeadLetterReason.Description   : {dlReason.Description}");
        Console.WriteLine($"[L6-E] DeadLetterReason.ExceptionType : {dlReason.ExceptionType}");
        Console.WriteLine($"[L6-E] DeadLetterReason.OccurredAtUtc : {dlReason.OccurredAtUtc:O}");

        var dlReason2 = new DeadLetterReason(
            ReasonCode: "DESERIALIZATION_FAILURE",
            Description: "Payload could not be deserialized.",
            ExceptionType: "System.Text.Json.JsonException",
            StackTrace: null,
            OccurredAtUtc: DateTimeOffset.UtcNow);
        Console.WriteLine($"[L6-E] DeadLetterReason (ctor) ReasonCode: {dlReason2.ReasonCode}");

        var customDlq = new InMemoryDeadLetterQueue();
        var dlResult = await customDlq.ForwardToDeadLetterAsync(
            invalidMsg,
            dlReason,
            context: null,
            cancellationToken: CancellationToken.None);
        ShowcasePrinter.PrintResult("L6-E IDeadLetterQueue.ForwardToDeadLetterAsync", dlResult);

        var rawPayload = app.Services.GetRequiredService<IMessageSerializer>()
                           .Serialize(invalidMsg);
        var dlResult2 = await customDlq.ForwardRawToDeadLetterAsync(
            rawPayload,
            dlReason,
            metadata: null,
            cancellationToken: CancellationToken.None);
        ShowcasePrinter.PrintResult("L6-E IDeadLetterQueue.ForwardRawToDeadLetterAsync", dlResult2);

        await app.StopAsync();
    }
}
