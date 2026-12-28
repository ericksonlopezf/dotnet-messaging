// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Showcase.Levels;

using System;
using System.Threading.Tasks;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Handlers;
using EricksonLopez.Messaging.Showcase.Support;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

public sealed class Level05_Processing : ILevel
{
    public int LevelNumber => 5;
    public string Title => "Background Processing & Hosting Lifecycle";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L5 — Background Processing & Hosting");

        using var app = ShowcasePrinter.BuildMinimalHost(
            s => s.AddMessageHandler<ScheduledReportMessage, ScheduledReportHandler>()
        );

        await app.StartAsync();

        var consumer = app.Services.GetRequiredService<IMessageConsumer>();
        var publisher = app.Services.GetRequiredService<IMessagePublisher>();

        Console.WriteLine("[L5] IMessageConsumer.StartAsync called by MessagingConsumerHostedService.");
        Console.WriteLine("[L5] Publishing a message while consumer is active...");

        var r = await publisher.PublishAsync(
            new ScheduledReportMessage(Guid.NewGuid(), "daily-sales", DateTimeOffset.UtcNow));
        ShowcasePrinter.PrintResult("L5 PublishAsync (background consumer active)", r);

        Console.WriteLine("[L5] Calling StopReceivingAsync...");
        await consumer.StopReceivingAsync();

        Console.WriteLine("[L5] Calling DrainInFlightMessagesAsync...");
        await consumer.DrainInFlightMessagesAsync();

        Console.WriteLine("[L5] Graceful shutdown complete.");

        if (consumer is IAsyncDisposable asyncDisposable)
        {
            await asyncDisposable.DisposeAsync();
            Console.WriteLine("[L5] MessageConsumer.DisposeAsync called.");
        }

        await app.StopAsync();

        var builder2 = Host.CreateApplicationBuilder();
        builder2.Services.AddMessaging();
        builder2.Services.AddMessageHandler<PingMessage, PingHandler>();
        using var app2 = builder2.Build();

        var consumer2 = app2.Services.GetRequiredService<IMessageConsumer>();
        if (consumer2 is MessageConsumer concreteConsumer)
        {
            concreteConsumer.AddDestination("ping.extra.v1");
            Console.WriteLine("[L5] MessageConsumer.AddDestination('ping.extra.v1') registered.");
        }
    }
}
