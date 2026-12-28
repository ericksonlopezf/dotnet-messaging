// Copyright © Erickson Lopez. MIT License.
using System.Text.Json.Serialization;

namespace EricksonLopez.Messaging.Benchmarks;

[JsonSourceGenerationOptions(
    WriteIndented = false,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    GenerationMode = JsonSourceGenerationMode.Default)]
[JsonSerializable(typeof(MessagingBenchmarks.BenchmarkOrderCreated))]
[JsonSerializable(typeof(MessagingBenchmarks.BenchmarkPaymentProcessed))]
internal sealed partial class BenchmarkJsonContext : JsonSerializerContext
{
}
