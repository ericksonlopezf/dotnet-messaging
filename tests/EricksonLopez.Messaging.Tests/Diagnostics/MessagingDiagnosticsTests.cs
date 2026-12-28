// Copyright © Erickson Lopez. MIT License.
using System;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using AwesomeAssertions;
using EricksonLopez.Messaging.Diagnostics;
using Xunit;

namespace EricksonLopez.Messaging.Tests.Diagnostics;

[Trait("Category", "Unit")]
public class MessagingDiagnosticsTests
{
    [Fact]
    public void Constants_WhenAccessed_HaveExpectedStandardValues()
    {
        // Assert
        MessagingDiagnostics.ActivitySourceName.Should().Be("EricksonLopez.Messaging");
        MessagingDiagnostics.MeterName.Should().Be("EricksonLopez.Messaging");
        MessagingDiagnostics.Version.Should().Be("3.0.0");
        MessagingDiagnostics.TagMessageType.Should().Be("messaging.message.type");
    }

    [Fact]
    public void ActivitySource_WhenAccessed_IsInitializedWithCanonicalNameAndVersion()
    {
        // Assert
        MessagingDiagnostics.ActivitySource.Should().NotBeNull();
        MessagingDiagnostics.ActivitySource.Name.Should().Be("EricksonLopez.Messaging");
        MessagingDiagnostics.ActivitySource.Version.Should().Be("3.0.0");
    }

    [Fact]
    public void Meter_WhenAccessed_IsInitializedWithCanonicalNameAndVersion()
    {
        // Assert
        MessagingDiagnostics.Meter.Should().NotBeNull();
        MessagingDiagnostics.Meter.Name.Should().Be("EricksonLopez.Messaging");
        MessagingDiagnostics.Meter.Version.Should().Be("3.0.0");
    }

    [Fact]
    public void MessagesPublished_WhenAccessed_HasExpectedProperties()
    {
        // Assert
        MessagingDiagnostics.MessagesPublished.Should().NotBeNull();
        MessagingDiagnostics.MessagesPublished.Name.Should().Be("messaging.publish.messages");
        MessagingDiagnostics.MessagesPublished.Unit.Should().Be("messages");
        MessagingDiagnostics.MessagesPublished.Description.Should().Be("Total count of messages published.");
    }

    [Fact]
    public void MessagesReceived_WhenAccessed_HasExpectedProperties()
    {
        // Assert
        MessagingDiagnostics.MessagesReceived.Should().NotBeNull();
        MessagingDiagnostics.MessagesReceived.Name.Should().Be("messaging.receive.messages");
        MessagingDiagnostics.MessagesReceived.Unit.Should().Be("messages");
        MessagingDiagnostics.MessagesReceived.Description.Should().Be("Total count of messages received.");
    }

    [Fact]
    public void MessagesFailed_WhenAccessed_HasExpectedProperties()
    {
        // Assert
        MessagingDiagnostics.MessagesFailed.Should().NotBeNull();
        MessagingDiagnostics.MessagesFailed.Name.Should().Be("messaging.failed.messages");
        MessagingDiagnostics.MessagesFailed.Unit.Should().Be("messages");
        MessagingDiagnostics.MessagesFailed.Description.Should().Be("Total count of failed message processing attempts.");
    }

    [Fact]
    public void ProcessingDuration_WhenAccessed_HasExpectedProperties()
    {
        // Assert
        MessagingDiagnostics.ProcessingDuration.Should().NotBeNull();
        MessagingDiagnostics.ProcessingDuration.Name.Should().Be("messaging.process.duration");
        MessagingDiagnostics.ProcessingDuration.Unit.Should().Be("ms");
        MessagingDiagnostics.ProcessingDuration.Description.Should().Be("Processing duration of messages in milliseconds.");
    }

    [Fact]
    public void MessagesDeduplicated_WhenAccessed_HasExpectedProperties()
    {
        // Assert
        MessagingDiagnostics.MessagesDeduplicated.Should().NotBeNull();
        MessagingDiagnostics.MessagesDeduplicated.Name.Should().Be("messaging.deduplicated.messages");
        MessagingDiagnostics.MessagesDeduplicated.Unit.Should().Be("messages");
        MessagingDiagnostics.MessagesDeduplicated.Description.Should().Be("Total count of duplicate messages detected and skipped.");
    }

    [Fact]
    public void InFlightMessages_WhenAccessed_HasExpectedProperties()
    {
        MessagingDiagnostics.InFlightMessages.Should().NotBeNull();
        MessagingDiagnostics.InFlightMessages.Name.Should().Be("messaging.in_flight.messages");
        MessagingDiagnostics.InFlightMessages.Unit.Should().Be("messages");
        MessagingDiagnostics.InFlightMessages.Description.Should().Be("Current number of in-flight messages being processed across consumers.");
    }

    [Fact]
    public void CreateMessageTypeTags_WhenCalled_ProducesTagListWithCanonicalTag()
    {
        var tags = MessagingDiagnostics.CreateMessageTypeTags("order.created");
        tags.Count.Should().Be(1);
        tags[0].Key.Should().Be("messaging.message.type");
        tags[0].Value.Should().Be("order.created");
    }

    [Fact]
    public void InFlightCounters_IncrementAndDecrement_UpdatesAtomicInFlightCount()
    {
        var initial = MessagingDiagnostics.InFlightCount;
        MessagingDiagnostics.IncrementInFlight();
        MessagingDiagnostics.InFlightCount.Should().Be(initial + 1);
        MessagingDiagnostics.DecrementInFlight();
        MessagingDiagnostics.InFlightCount.Should().Be(initial);
    }
}
