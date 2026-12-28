// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Showcase.Levels;

using System;
using System.Text.Json.Serialization.Metadata;
using System.Threading.Tasks;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Handlers;
using EricksonLopez.Messaging.Showcase.Support;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

public sealed class Level01_QuickStart : ILevel
{
    public int LevelNumber => 1;
    public string Title => "Quick Start";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L1 — Quick Start");

        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddMessaging();
        builder.Services.AddSingleton<IJsonTypeInfoResolver>(ShowcaseJsonContext.Default);
        builder.Services.AddMessageHandler<PingMessage, PingHandler>();
        using var host = builder.Build();

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IMessagePublisher>();
        var result = await publisher.PublishAsync(new PingMessage("hello"));

        ShowcasePrinter.PrintResult("L1 PublishAsync (minimal)", result);

        await host.StopAsync();
    }
}
