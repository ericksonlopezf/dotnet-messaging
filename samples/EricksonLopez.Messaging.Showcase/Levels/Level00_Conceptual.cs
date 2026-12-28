// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Showcase.Support;
using EricksonLopez.Result;

namespace EricksonLopez.Messaging.Showcase.Levels;

public sealed class Level00_Conceptual : ILevel
{
    public int LevelNumber => 0;
    public string Title => "Conceptual & Invariant Foundation";

    public Task RunAsync()
    {
        ShowcasePrinter.Section("L0 — Conceptual & Invariant Foundation");

        Console.WriteLine("[L0] Problem Solved:");
        Console.WriteLine("     1. Eliminates runtime reflection and dynamic assembly scanning that break Native AOT.");
        Console.WriteLine("     2. Replaces exception-driven business error handling with explicit ValueTask<Result>.");
        Console.WriteLine("     3. Insulates domain contracts from broker-specific SDK leakage across 5 transports.");
        Console.WriteLine();
        Console.WriteLine("[L0] Core Architectural Invariants:");
        Console.WriteLine("     - Dispatch Boundary   : Compile-time Roslyn handler discovery & JsonSerializerContext.");
        Console.WriteLine("     - Failure Boundary    : Validation/NotFound errors ack cleanly; transient faults retry/requeue.");
        Console.WriteLine("     - Ordering Boundary   : PartitionKey hashing serializes per-key execution in channels/brokers.");
        Console.WriteLine("     - Idempotency Boundary: Bounded LRU + distributed fencing claim lifecycle prevents duplicate side effects.");
        Console.WriteLine();
        Console.WriteLine($"[L0] ActivitySource : {MessagingDiagnostics.ActivitySourceName}");
        Console.WriteLine($"[L0] Meter          : {MessagingDiagnostics.MeterName}");
        Console.WriteLine($"[L0] Version        : {MessagingDiagnostics.Version}");

        // Minimal contrast: explicit functional Result vs throwing an exception for domain validation
        var domainRejection = Result.Result.Failure(
            Error.Validation("Order.InvalidTotal", "Order total must be strictly positive."));
        ShowcasePrinter.PrintResult("L0 Contrast (Functional Result without stack unwind)", domainRejection);

        return Task.CompletedTask;
    }
}
