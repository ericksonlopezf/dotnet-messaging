// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.AotSmokeTest;

public sealed record TestOrderCreated(Guid Id, string OrderNumber, decimal Total);
