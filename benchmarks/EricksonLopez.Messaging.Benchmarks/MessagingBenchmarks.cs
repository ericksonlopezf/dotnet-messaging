// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.ObjectPool;

namespace EricksonLopez.Messaging.Benchmarks;

using Error = EricksonLopez.Result.Error;
using Result = EricksonLopez.Result.Result;

[MemoryDiagnoser]
public class MessagingBenchmarks : IDisposable
{
    [MessageType("benchmarks.order-created.v1")]
    public sealed record BenchmarkOrderCreated(Guid OrderId, decimal Total) : IMessage;

    [MessageType("benchmarks.payment-processed.v1")]
    public sealed record BenchmarkPaymentProcessed(Guid PaymentId, decimal Amount) : IMessage;

    public sealed class BenchmarkOrderCreatedHandler : IMessageHandler<BenchmarkOrderCreated>
    {
        public ValueTask<Result> HandleAsync(
            BenchmarkOrderCreated message,
            MessageContext context,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result.Success());
    }

    public sealed class BenchmarkPaymentProcessedHandler : IMessageHandler<BenchmarkPaymentProcessed>
    {
        public ValueTask<Result> HandleAsync(
            BenchmarkPaymentProcessed message,
            MessageContext context,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result.Success());
    }

    private sealed class PassThroughMiddleware : IMessageMiddleware
    {
        public ValueTask<Result> InvokeAsync(
            MessageContext context,
            MessageExecutionDelegate next,
            CancellationToken cancellationToken) =>
            next(context, cancellationToken);
    }

    private ServiceProvider _serviceProvider = null!;
    private IMessageSerializer _serializer = null!;
    private DefaultMessageDispatcher _dispatcher = null!;
    private DefaultMessageDispatcher _dispatcherPooled = null!;
    private DefaultMessageDispatcher _dispatcherWithPipeline = null!;
    private MessageExecutionDelegate _compiledZeroAllocChain = null!;
    private MessageContext _reusableContext = null!;
    private ArrayBufferWriter<byte> _reusableBufferWriter = null!;
    private InMemoryMessageTransport _transport = null!;
    private MessagePublisher _publisher = null!;
    private ReadOnlyMemory<byte> _payload;
    private TransportMessageMetadata _metadata = null!;
    private BenchmarkOrderCreated _sampleMessage = null!;
    private CancellationTokenSource _cancelledCts = null!;
    private bool _disposed;

    [GlobalSetup]
    public void Setup()
    {
        var services = new ServiceCollection();
        services.AddScoped<BenchmarkOrderCreatedHandler>();
        services.AddScoped<BenchmarkPaymentProcessedHandler>();
        _serviceProvider = services.BuildServiceProvider();

        _serializer = new NativeAotJsonSerializer(BenchmarkJsonContext.Default);
        _dispatcher = new DefaultMessageDispatcher(_serializer);
        _dispatcher.RegisterHandler<BenchmarkOrderCreated, BenchmarkOrderCreatedHandler>("benchmarks.order-created.v1");
        _dispatcher.RegisterHandler<BenchmarkPaymentProcessed, BenchmarkPaymentProcessedHandler>("benchmarks.payment-processed.v1");

        var contextPool = new DefaultObjectPool<MessageContext>(new MessageContextPooledObjectPolicy(), maximumRetained: 256);
        _dispatcherPooled = new DefaultMessageDispatcher(_serializer, contextPool: contextPool);
        _dispatcherPooled.RegisterHandler<BenchmarkOrderCreated, BenchmarkOrderCreatedHandler>("benchmarks.order-created.v1");

        var middlewares = new IMessageMiddleware[]
        {
            new TracingMiddleware(),
            new LoggingMiddleware(),
            new ExceptionHandlingMiddleware()
        };
        _dispatcherWithPipeline = new DefaultMessageDispatcher(_serializer, middlewares: middlewares, contextPool: contextPool);
        _dispatcherWithPipeline.RegisterHandler<BenchmarkOrderCreated, BenchmarkOrderCreatedHandler>("benchmarks.order-created.v1");

        var zeroAllocPipeline = new MiddlewarePipeline(new IMessageMiddleware[]
        {
            new PassThroughMiddleware(),
            new PassThroughMiddleware(),
            new PassThroughMiddleware()
        });
        _compiledZeroAllocChain = zeroAllocPipeline.BuildChain(static (_, _) => ValueTask.FromResult(Result.Success()));

        _transport = new InMemoryMessageTransport();
        _publisher = new MessagePublisher(_transport, _serializer);

        _sampleMessage = new BenchmarkOrderCreated(Guid.NewGuid(), 199.99m);
        _payload = _serializer.Serialize(_sampleMessage);
        _metadata = TransportMessageMetadata.Create("benchmarks.order-created.v1");
        _reusableContext = new MessageContext(_metadata, _serviceProvider, CancellationToken.None)
        {
            Message = _sampleMessage
        };
        _reusableBufferWriter = new ArrayBufferWriter<byte>(256);
        _serializer.Serialize(_sampleMessage, _reusableBufferWriter);
        _reusableBufferWriter.Clear();

        _cancelledCts = new CancellationTokenSource();
        _cancelledCts.Cancel();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        Dispose();
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _cancelledCts?.Dispose();
        _transport?.Dispose();
        _serviceProvider?.Dispose();
    }

    [Benchmark]
    public ValueTask<Result> ZeroAlloc_MiddlewarePipeline_InvokeChain()
    {
        return _compiledZeroAllocChain(_reusableContext, CancellationToken.None);
    }

    [Benchmark]
    public string ZeroAlloc_MessageTypeCache_ResolveTypeName()
    {
        return MessageTypeCache<BenchmarkOrderCreated>.TypeName;
    }

    [Benchmark(Baseline = true)]
    public async ValueTask<Result> Dispatch_Simple()
    {
        using var scope = _serviceProvider.CreateScope();
        return await _dispatcher.DispatchAsync(
            "benchmarks.order-created.v1",
            _payload,
            _metadata,
            scope.ServiceProvider,
            CancellationToken.None);
    }

    [Benchmark]
    public async ValueTask<Result> Dispatch_PooledContext()
    {
        using var scope = _serviceProvider.CreateScope();
        return await _dispatcherPooled.DispatchAsync(
            "benchmarks.order-created.v1",
            _payload,
            _metadata,
            scope.ServiceProvider,
            CancellationToken.None);
    }

    [Benchmark]
    public async ValueTask<Result> Dispatch_WithDefaultPipeline()
    {
        using var scope = _serviceProvider.CreateScope();
        return await _dispatcherWithPipeline.DispatchAsync(
            "benchmarks.order-created.v1",
            _payload,
            _metadata,
            scope.ServiceProvider,
            CancellationToken.None);
    }

    [Benchmark]
    public async ValueTask<Result> Dispatch_CancelledPath()
    {
        try
        {
            return await _dispatcher.DispatchAsync(
                "benchmarks.order-created.v1",
                _payload,
                _metadata,
                _serviceProvider,
                _cancelledCts.Token);
        }
        catch (OperationCanceledException)
        {
            return Result.Success();
        }
    }

    [Benchmark]
    public async ValueTask<Result> Publish_Message()
    {
        return await _publisher.PublishAsync(_sampleMessage);
    }

    [Benchmark]
    public async ValueTask<Result> Send_Message()
    {
        return await _publisher.SendAsync(_sampleMessage, "order-queue");
    }

    [Benchmark]
    public ReadOnlyMemory<byte> Serialization_Serialize()
    {
        return _serializer.Serialize(_sampleMessage);
    }

    [Benchmark]
    public int Serialization_SerializeBufferWriter()
    {
        _reusableBufferWriter.Clear();
        _serializer.Serialize(_sampleMessage, _reusableBufferWriter);
        return _reusableBufferWriter.WrittenCount;
    }

    [Benchmark]
    public BenchmarkOrderCreated Deserialization_Deserialize()
    {
        return _serializer.Deserialize<BenchmarkOrderCreated>(_payload);
    }

    [Benchmark]
    public string Handler_ResolveTypeName()
    {
        return MessageTypeCache<BenchmarkOrderCreated>.TypeName;
    }
}
