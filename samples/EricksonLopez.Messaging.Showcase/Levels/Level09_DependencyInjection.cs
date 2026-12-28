// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using Confluent.Kafka;
using EricksonLopez.Messaging.Events;
using EricksonLopez.Messaging.Idempotency;
using EricksonLopez.Messaging.Showcase.Support;
using EricksonLopez.Messaging.Transport.AwsSqs;
using EricksonLopez.Messaging.Transport.AzureServiceBus;
using EricksonLopez.Messaging.Transport.Kafka;
using EricksonLopez.Messaging.Transport.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging.Showcase.Levels;

public sealed class Level09_DependencyInjection : ILevel
{
    public int LevelNumber => 9;
    public string Title => "Broker Extensions & DI Registration";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L9 — Broker Extensions (Configuration)");

        Console.WriteLine("[L9-A] RabbitMQ transport configuration:");
        var rabbitOpts = new RabbitMqTransportOptions
        {
            HostName = "localhost",
            Port = 5672,
            VirtualHost = "/",
            UserName = "guest",
            Password = "guest",
            Uri = null,
            UseSsl = false,
            SslServerName = null,
            ExchangeName = "showcase.direct",
            PersistentDelivery = true,
            EnablePublisherConfirms = true,
            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(5)
        };
        Console.WriteLine($"[L9-A] RabbitMqTransportOptions: {rabbitOpts.HostName}:{rabbitOpts.Port}{rabbitOpts.VirtualHost}, Exchange='{rabbitOpts.ExchangeName}', Confirms={rabbitOpts.EnablePublisherConfirms}");

        Console.WriteLine("[L9-B] Kafka transport configuration:");
        var kafkaOpts = new KafkaTransportOptions
        {
            BootstrapServers = "localhost:9092",
            GroupId = "ericksonlopez-messaging-group",
            ClientId = "showcase-kafka-client",
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            Acks = Acks.All,
            EnableIdempotence = true,
            RejectPossiblyPersisted = true,
            MaxPendingOffsetsPerPartition = 1000,
            AllowOffsetGapBridgingOnOverflow = false,
            SecurityProtocol = SecurityProtocol.Plaintext,
            SaslMechanism = null,
            SaslUsername = null,
            SaslPassword = null,
            SslCaLocation = null
        };
        Console.WriteLine($"[L9-B] KafkaTransportOptions: {kafkaOpts.BootstrapServers}, GroupId={kafkaOpts.GroupId}, MaxPending={kafkaOpts.MaxPendingOffsetsPerPartition}");

        Console.WriteLine("[L9-C] Azure Service Bus transport configuration:");
        var asbOpts = new AzureServiceBusTransportOptions
        {
            ConnectionString = "Endpoint=sb://localhost/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=mock=",
            FullyQualifiedNamespace = string.Empty,
            Credential = null,
            SubscriptionName = "showcase-sub",
            UseSessions = false,
            MaxAutoLockRenewalDuration = TimeSpan.FromMinutes(5)
        };
        Console.WriteLine($"[L9-C] AzureServiceBusTransportOptions: Subscription={asbOpts.SubscriptionName}, UseSessions={asbOpts.UseSessions}");

        Console.WriteLine("[L9-D] AWS SQS transport configuration:");
        var sqsOpts = new AwsSqsTransportOptions
        {
            Region = "us-east-1",
            ServiceUrl = null,
            WaitTimeSeconds = 20,
            MaxNumberOfMessages = 10,
            UseRawJsonPayload = true
        };
        Console.WriteLine($"[L9-D] AwsSqsTransportOptions: Region={sqsOpts.Region}, Wait={sqsOpts.WaitTimeSeconds}s, RawJson={sqsOpts.UseRawJsonPayload}");

        Console.WriteLine("[L9-E] MessagingEventsOptions & MessagingIdempotencyOptions:");
        var eventsOpts = new MessagingEventsOptions
        {
            ThrowOnFailure = true,
            UseCloudEventsEnvelope = false,
            PropagateCloudEventsHeaders = true,
            DefaultSource = "urn:ericksonlopez:showcase",
            SchemaBaseUri = new Uri("https://schemas.ericksonlopez.dev/")
        };
        var idempOpts = new MessagingIdempotencyOptions()
            .WithScope(MessagingIdempotencyOptions.DefaultScope)
            .WithTenantId(null)
            .WithRetentionBuffer(TimeSpan.FromMinutes(5))
            .WithFingerprintProvider(id => id);
        Console.WriteLine($"[L9-E] MessagingEventsOptions.ThrowOnFailure={eventsOpts.ThrowOnFailure}, MessagingIdempotencyOptions.Scope={idempOpts.Scope}");

        var brokerServices = new ServiceCollection();
        brokerServices.AddRabbitMqMessagingTransport(opts =>
        {
            opts.HostName = rabbitOpts.HostName;
            opts.ExchangeName = rabbitOpts.ExchangeName;
        });
        brokerServices.AddKafkaMessagingTransport(opts =>
        {
            opts.BootstrapServers = kafkaOpts.BootstrapServers;
            opts.GroupId = kafkaOpts.GroupId;
        });
        brokerServices.AddAzureServiceBusMessagingTransport(opts =>
        {
            opts.ConnectionString = asbOpts.ConnectionString;
            opts.SubscriptionName = asbOpts.SubscriptionName;
        });
        brokerServices.AddAwsSqsMessagingTransport(opts =>
        {
            opts.Region = sqsOpts.Region;
            opts.UseRawJsonPayload = sqsOpts.UseRawJsonPayload;
        });
        brokerServices.AddMessagingEventPublisher(opts =>
        {
            opts.ThrowOnFailure = true;
        });

        // Verify offline client readiness checks for Azure Service Bus and AWS SQS (zero network I/O)
        await using var asbTransport = new AzureServiceBusMessageTransport(Options.Create(asbOpts));
        var asbReadiness = await asbTransport.CheckReadinessAsync();
        Console.WriteLine($"[L9-C] AzureServiceBusMessageTransport.CheckReadinessAsync: {asbReadiness.Status}");

        await using var sqsTransport = new AwsSqsMessageTransport(Options.Create(sqsOpts));
        var sqsReadiness = await sqsTransport.CheckReadinessAsync();
        Console.WriteLine($"[L9-D] AwsSqsMessageTransport.CheckReadinessAsync: {sqsReadiness.Status}");

        Console.WriteLine("       [SUCCESS] All 5 broker & event publisher extensions registered via DI successfully.");
    }
}
