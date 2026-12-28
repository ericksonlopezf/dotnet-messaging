// Copyright © Erickson Lopez. MIT License.
using System;
using AwesomeAssertions;
using EricksonLopez.Messaging.Events;
using Xunit;

namespace EricksonLopez.Messaging.Events.Tests;

[Trait("Category", "Unit")]
public sealed class MessagingEventsOptionsTests
{
    [Fact]
    public void Options_Defaults_AreConfiguredProperly()
    {
        var options = new MessagingEventsOptions();

        options.ThrowOnFailure.Should().BeTrue();
        options.DestinationResolver.Should().BeNull();
        options.OnPublishFailed.Should().BeNull();
        options.UseCloudEventsEnvelope.Should().BeFalse();
        options.PropagateCloudEventsHeaders.Should().BeFalse();
        options.DefaultSource.Should().BeNull();
        options.SchemaBaseUri.Should().BeNull();
    }

    [Fact]
    public void Options_CustomValues_CanBeAssigned()
    {
        var schemaBase = new Uri("https://schemas.ericksonlopez.dev/events");
        var options = new MessagingEventsOptions
        {
            ThrowOnFailure = false,
            DestinationResolver = t => $"custom.{t.Name}",
            UseCloudEventsEnvelope = true,
            PropagateCloudEventsHeaders = true,
            DefaultSource = "urn:ericksonlopez:orders",
            SchemaBaseUri = schemaBase
        };

        options.ThrowOnFailure.Should().BeFalse();
        options.DestinationResolver.Should().NotBeNull();
        options.DestinationResolver!(typeof(string)).Should().Be("custom.String");
        options.UseCloudEventsEnvelope.Should().BeTrue();
        options.PropagateCloudEventsHeaders.Should().BeTrue();
        options.DefaultSource.Should().Be("urn:ericksonlopez:orders");
        options.SchemaBaseUri.Should().Be(schemaBase);
    }
}
