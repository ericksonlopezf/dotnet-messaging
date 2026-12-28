// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Showcase.Levels;

using System;
using System.Buffers;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Handlers;
using EricksonLopez.Messaging.Showcase.Support;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;

public sealed class Level08_Customization : ILevel
{
    public int LevelNumber => 8;
    public string Title => "Custom Middleware, Serializers & Transports";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L8 — Customisation");

        Console.WriteLine("[L8-A] Custom IMessageMiddleware: see AuditMiddleware below.");

        var pipeline = new MiddlewarePipeline(new IMessageMiddleware[]
        {
            new AuditMiddleware(),
            new RetryMiddleware(maxRetries: 2, initialDelay: TimeSpan.FromMilliseconds(10))
        });

        using var app = ShowcasePrinter.BuildMinimalHost(s => s.AddMessageHandler<PingMessage, PingHandler>());
        await app.StartAsync();

        var pipelineCtx = new MessageContext(
            TransportMessageMetadata.Create("ping.v1"),
            app.Services,
            CancellationToken.None)
        { Message = new PingMessage("pipeline-test") };

        var pipelineResult = await pipeline.ExecuteAsync(
            pipelineCtx,
            (_, _) => ValueTask.FromResult(Result.Success()));
        ShowcasePrinter.PrintResult("L8-B MiddlewarePipeline.ExecuteAsync", pipelineResult);

        Console.WriteLine("[L8-C] Custom IMessageTransport: see CustomBatchTransport below.");

        var customTransport = new CustomBatchTransport();

        var rawMeta = TransportMessageMetadata.Create("ping.v1");
        var rawPayload = new byte[] { 0x7B, 0x7D };
        var rawResult = await customTransport.PublishRawAsync(
            "custom.destination",
            rawPayload,
            rawMeta);
        ShowcasePrinter.PrintResult("L8-C IMessageTransport.PublishRawAsync", rawResult);

        var batch = new List<(ReadOnlyMemory<byte>, TransportMessageMetadata)>
        {
            (rawPayload, TransportMessageMetadata.Create("ping.v1")),
            (rawPayload, TransportMessageMetadata.Create("ping.v1")),
        };
        var batchResult = await customTransport.PublishBatchRawAsync("custom.destination", batch);
        ShowcasePrinter.PrintResult("L8-C IBatchMessageTransport.PublishBatchRawAsync", batchResult);

        await customTransport.DisposeAsync();

        IMessageSerializer serializer1 = new NativeAotJsonSerializer();
        Console.WriteLine($"[L8-D] NativeAotJsonSerializer() ContentType: {serializer1.ContentType}");

        IMessageSerializer serializer2a = new NativeAotJsonSerializer((IJsonTypeInfoResolver)ShowcaseJsonContext.Default);
        Console.WriteLine($"[L8-D] NativeAotJsonSerializer(IJsonTypeInfoResolver) ContentType: {serializer2a.ContentType}");

        var diJsonOptions = Microsoft.Extensions.Options.Options.Create(new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            TypeInfoResolver = ShowcaseJsonContext.Default
        });
        IMessageSerializer serializer2b = new NativeAotJsonSerializer(ShowcaseJsonContext.Default, diJsonOptions);
        Console.WriteLine($"[L8-D] NativeAotJsonSerializer(IJsonTypeInfoResolver?, IOptions<>?) ContentType: {serializer2b.ContentType}");

        var jsonOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            WriteIndented = false,
            TypeInfoResolver = JsonTypeInfoResolver.Combine(
                ShowcaseJsonContext.Default,
                MessagingJsonContext.Default)
        };
        IMessageSerializer serializer2 = new NativeAotJsonSerializer(jsonOptions);

        var ping = new PingMessage("serializer-test");
        var bytes = serializer2.Serialize(ping);
        Console.WriteLine($"[L8-D] Serialize<PingMessage> byte count: {bytes.Length}");

        var buffer = new ArrayBufferWriter<byte>();
        serializer2.Serialize(ping, buffer);
        Console.WriteLine($"[L8-D] Serialize<PingMessage> (IBufferWriter) byte count: {buffer.WrittenCount}");

        var deserialized = serializer2.Deserialize<PingMessage>(bytes);
        Console.WriteLine($"[L8-D] Deserialize<PingMessage>.Payload: {deserialized.Payload}");

        var deserializedObj = serializer2.Deserialize(bytes, typeof(PingMessage));
        Console.WriteLine($"[L8-D] Deserialize(bytes, Type) type: {deserializedObj.GetType().Name}");

        Console.WriteLine($"[L8-D] MessagingJsonContext.Default is not null: {MessagingJsonContext.Default is not null}");

        IMessageSerializer customXmlSerializer = new CustomXmlSerializer();
        if (!string.Equals(customXmlSerializer.ContentType, "application/xml", StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Expected ContentType 'application/xml', got '{customXmlSerializer.ContentType}'.");
        }

        var xmlBytes = customXmlSerializer.Serialize(ping);
        var xmlBuffer = new ArrayBufferWriter<byte>();
        customXmlSerializer.Serialize(ping, xmlBuffer);
        var xmlRoundTrip = customXmlSerializer.Deserialize<PingMessage>(xmlBytes);
        var xmlRoundTripObj = (PingMessage)customXmlSerializer.Deserialize(xmlBuffer.WrittenMemory, typeof(PingMessage));
        if (!string.Equals(xmlRoundTrip.Payload, ping.Payload, StringComparison.Ordinal) ||
            !string.Equals(xmlRoundTripObj.Payload, ping.Payload, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("CustomXmlSerializer round-trip payload mismatch.");
        }

        Console.WriteLine(
            $"[L8-D] CustomXmlSerializer ContentType={customXmlSerializer.ContentType}, RoundTrip={xmlRoundTrip.Payload}, Bytes={xmlBytes.Length}");

        var dispatcher = app.Services.GetRequiredService<IMessageDispatcher>();
        Console.WriteLine($"[L8-E] IMessageDispatcher concrete type: {dispatcher.GetType().Name}");

        Console.WriteLine("[L8-F] IHandlerRegistration.TypeName is used by AddMessageHandler<T,H> internally.");
        Console.WriteLine("       HandlerRegistrationBase provides shared TypeName storage.");
        Console.WriteLine("[L8-G] IMessageUpcasterInvoker.SourceType returns the old message CLR type.");
        Console.WriteLine("       MessageUpcasterInvoker<TOld,TNew,TUpcaster> adapts typed upcasters.");

        await app.StopAsync();
    }
}
