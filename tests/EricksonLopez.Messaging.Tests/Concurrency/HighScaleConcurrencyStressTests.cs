// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Tests.Concurrency;

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

[CollectionDefinition("NonParallelStressCollection", DisableParallelization = true)]
public sealed class NonParallelStressCollectionDefinition;

[Collection("NonParallelStressCollection")]
[Trait("Category", "Concurrency")]
public class HighScaleConcurrencyStressTests
{
    public sealed class AtomicStressCounter
    {
        private int _count;
        private readonly int _expected;
        private readonly TaskCompletionSource<bool> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ConcurrentDictionary<int, byte> _receivedIds = new();

        public AtomicStressCounter(int expected) => _expected = expected;

        public int Count => Volatile.Read(ref _count);
        public Task CompletionTask => _tcs.Task;
        public int UniqueReceivedCount => _receivedIds.Count;

        public void Record(int id)
        {
            _receivedIds.TryAdd(id, 0);
            if (Interlocked.Increment(ref _count) >= _expected)
            {
                _tcs.TrySetResult(true);
            }
        }
    }

    [MessageType("stress.op.v1")]
    public sealed record StressOpMessage(int OpId, string? PartitionKey = null) : IMessage;

    public sealed class StressOpHandler : IMessageHandler<StressOpMessage>
    {
        private readonly AtomicStressCounter _counter;

        public StressOpHandler(AtomicStressCounter counter) => _counter = counter;

        public ValueTask<Result> HandleAsync(
            StressOpMessage message,
            MessageContext context,
            CancellationToken cancellationToken = default)
        {
            _counter.Record(message.OpId);
            return ValueTask.FromResult(Result.Success());
        }
    }

    private static (ServiceProvider Provider, IMessagePublisher Publisher, IMessageConsumer Consumer) SetupEnvironment(
        AtomicStressCounter counter,
        int maxConcurrency = 4)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(counter);
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddMessaging();
        services.Configure<MessageConsumerOptions>(opt =>
        {
            opt.MaxConcurrency = maxConcurrency;
        });
        services.AddMessageHandler<StressOpMessage, StressOpHandler>();

        var sp = services.BuildServiceProvider();
        var publisher = sp.GetRequiredService<IMessagePublisher>();
        var consumer = sp.GetRequiredService<IMessageConsumer>();

        if (consumer is MessageConsumer concreteConsumer)
        {
            concreteConsumer.AddDestination("stress.op.v1");
        }

        return (sp, publisher, consumer);
    }

    [Fact]
    public async Task StressTest_10Operations_ConcurrentPublishAndConsume_ZeroLossZeroDeadlock()
    {
        const int ops = 10;
        var counter = new AtomicStressCounter(ops);
        var (sp, publisher, consumer) = SetupEnvironment(counter);
        await consumer.StartAsync();

        var tasks = new Task[ops];
        for (int i = 0; i < ops; i++)
        {
            int id = i;
            tasks[i] = publisher.PublishAsync(new StressOpMessage(id)).AsTask();
        }
        await Task.WhenAll(tasks);

        var completed = await Task.WhenAny(counter.CompletionTask, Task.Delay(5000));
        completed.Should().BeSameAs(counter.CompletionTask);

        counter.Count.Should().Be(ops);
        counter.UniqueReceivedCount.Should().Be(ops);

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync();
        await sp.DisposeAsync();
    }

    [Fact]
    public async Task StressTest_100Operations_ConcurrentPublishAndConsume_ZeroLossZeroDeadlock()
    {
        const int ops = 100;
        var counter = new AtomicStressCounter(ops);
        var (sp, publisher, consumer) = SetupEnvironment(counter);
        await consumer.StartAsync();

        var tasks = new Task[ops];
        for (int i = 0; i < ops; i++)
        {
            int id = i;
            tasks[i] = publisher.PublishAsync(new StressOpMessage(id)).AsTask();
        }
        await Task.WhenAll(tasks);

        var completed = await Task.WhenAny(counter.CompletionTask, Task.Delay(5000));
        completed.Should().BeSameAs(counter.CompletionTask);

        counter.Count.Should().Be(ops);
        counter.UniqueReceivedCount.Should().Be(ops);

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync();
        await sp.DisposeAsync();
    }

    [Fact]
    public async Task StressTest_1000Operations_MultiThreadedPublishAndConsume_ZeroLossZeroDeadlock()
    {
        const int ops = 1000;
        var counter = new AtomicStressCounter(ops);
        var (sp, publisher, consumer) = SetupEnvironment(counter, maxConcurrency: 8);
        await consumer.StartAsync();

        const int workerCount = 10;
        const int perWorker = ops / workerCount;
        var workers = new Task[workerCount];

        for (int w = 0; w < workerCount; w++)
        {
            int workerId = w;
            workers[w] = Task.Run(async () =>
            {
                for (int m = 0; m < perWorker; m++)
                {
                    int id = workerId * perWorker + m;
                    await publisher.PublishAsync(new StressOpMessage(id));
                }
            });
        }
        await Task.WhenAll(workers);

        var completed = await Task.WhenAny(counter.CompletionTask, Task.Delay(10000));
        completed.Should().BeSameAs(counter.CompletionTask);

        counter.Count.Should().Be(ops);
        counter.UniqueReceivedCount.Should().Be(ops);

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync();
        await sp.DisposeAsync();
    }

    [Fact]
    public async Task StressTest_10000Operations_ParallelForAsync_ZeroLossZeroDeadlock()
    {
        const int ops = 10000;
        var counter = new AtomicStressCounter(ops);
        var (sp, publisher, consumer) = SetupEnvironment(counter, maxConcurrency: 16);
        await consumer.StartAsync();

        var options = new ParallelOptions { MaxDegreeOfParallelism = Environment.ProcessorCount * 2 };
        await Parallel.ForAsync(0, ops, options, async (i, ct) =>
        {
            await publisher.PublishAsync(new StressOpMessage(i), cancellationToken: ct);
        });

        var completed = await Task.WhenAny(counter.CompletionTask, Task.Delay(15000));
        completed.Should().BeSameAs(counter.CompletionTask);

        counter.Count.Should().Be(ops);
        counter.UniqueReceivedCount.Should().Be(ops);

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync();
        await sp.DisposeAsync();
    }

    [Fact]
    public async Task StressTest_PartitionedSharding_ContentionAcross16Partitions_ZeroLoss()
    {
        const int ops = 2000;
        var counter = new AtomicStressCounter(ops);
        var (sp, publisher, consumer) = SetupEnvironment(counter, maxConcurrency: 16);
        await consumer.StartAsync();

        await Parallel.ForAsync(0, ops, async (i, ct) =>
        {
            string key = $"tenant-{i % 16}";
            await publisher.PublishAsync(
                new StressOpMessage(i, key),
                new MessagePublishOptions { PartitionKey = key },
                cancellationToken: ct);
        });

        var completed = await Task.WhenAny(counter.CompletionTask, Task.Delay(10000));
        completed.Should().BeSameAs(counter.CompletionTask);

        counter.Count.Should().Be(ops);
        counter.UniqueReceivedCount.Should().Be(ops);

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync();
        await sp.DisposeAsync();
    }
}
