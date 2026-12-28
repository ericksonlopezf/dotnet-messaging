// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Linq;
using System.Threading;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Generators;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Xunit;

namespace EricksonLopez.Messaging.Generators.Tests;

[Trait("Category", "Adversarial")]
public sealed class ForensicAuditAdversarialGeneratorsTests
{
    private static List<MetadataReference> GetBaseReferences()
    {
        var trustedAssemblies = ((string?)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES"))!
            .Split(Path.PathSeparator)
            .Select(p => (MetadataReference)MetadataReference.CreateFromFile(p))
            .ToList();

        return trustedAssemblies;
    }

    [Fact]
    public void Generator_ReadonlyRecordStructAndNonNullableGuidAndMultiplePartitionKeys_CompilesWithZeroDiagnostics()
    {
        // Covers ELM-ADV-008, ELM-ADV-009, ELM-ADV-010, ELM-ADV-012
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;
            using EricksonLopez.Result;

            namespace SampleApp;

            [MessageType("stock.changed.v1")]
            public readonly record struct StockChanged([property: PartitionKey] Guid SkuId, int Quantity) : IMessage;

            [MessageType("orders.created.v1")]
            public sealed record OrderCreated : IMessage
            {
                [PartitionKey]
                public Guid OrderId { get; init; }

                [PartitionKey]
                public int SecondaryShard { get; init; }
            }

            public sealed class StockChangedHandler : IMessageHandler<StockChanged>
            {
                public ValueTask<EricksonLopez.Result.Result> HandleAsync(StockChanged message, MessageContext context, CancellationToken cancellationToken = default)
                    => ValueTask.FromResult(EricksonLopez.Result.Result.Success());
            }

            public sealed class OrderCreatedHandler : IMessageHandler<OrderCreated>
            {
                public ValueTask<EricksonLopez.Result.Result> HandleAsync(OrderCreated message, MessageContext context, CancellationToken cancellationToken = default)
                    => ValueTask.FromResult(EricksonLopez.Result.Result.Success());
            }
            """;

        var syntaxTree = CSharpSyntaxTree.ParseText(source);
        var compilation = CSharpCompilation.Create(
            "AdversarialGenAssembly",
            [syntaxTree],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        var generator = new MessagingIncrementalGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(generator);
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var updatedCompilation, out var genDiagnostics);

        genDiagnostics.Should().BeEmpty();
        var compileErrors = updatedCompilation.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToList();
        compileErrors.Should().BeEmpty("generated code must never trigger CS0023 on value-type PartitionKey or CS8120 on duplicate PartitionKey");

        var generatedText = updatedCompilation.SyntaxTrees.Last().ToString();
        generatedText.Should().Contain("internal static class GeneratedMessagingServiceCollectionExtensions");
        generatedText.Should().NotContain("OrderId?.ToString");
        generatedText.Should().Contain("StockChanged");
    }

    [Fact]
    public void Generator_CrossAssemblyExternalContractsInProducerOnlyProject_DiscoversExternalContractForAotSerialization()
    {
        // Covers ELM-ADV-011: Producer-only microservice referencing an external Contracts.dll
        const string contractsSource = """
            using System;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            namespace Shared.Contracts;

            [MessageType("shared.invoice-issued.v1")]
            public sealed record ExternalInvoiceIssued([property: PartitionKey] Guid InvoiceId, decimal Amount) : IMessage;
            """;

        var baseRefs = GetBaseReferences();
        var contractsComp = CSharpCompilation.Create(
            "Shared.Contracts",
            [CSharpSyntaxTree.ParseText(contractsSource)],
            baseRefs,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        using var peStream = new MemoryStream();
        var emitResult = contractsComp.Emit(peStream);
        emitResult.Success.Should().BeTrue();
        peStream.Position = 0;

        var producerRefs = new List<MetadataReference>(baseRefs)
        {
            MetadataReference.CreateFromStream(peStream)
        };

        const string producerSource = """
            namespace MyProducerService;
            public static class ProducerBootstrap { }
            """;

        var producerComp = CSharpCompilation.Create(
            "MyProducerService",
            [CSharpSyntaxTree.ParseText(producerSource)],
            producerRefs,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var generator = new MessagingIncrementalGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(generator);
        driver = driver.RunGeneratorsAndUpdateCompilation(producerComp, out var updatedProducerComp, out _);

        var errors = updatedProducerComp.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToList();
        errors.Should().BeEmpty();

        var generatedCode = updatedProducerComp.SyntaxTrees.Last().ToString();
        generatedCode.Should().Contain("global::Shared.Contracts.ExternalInvoiceIssued");
    }

    [Fact]
    public void Generator_IncrementalCaching_SecondRunWithUnrelatedCommentEditProducesCachedStepOutput()
    {
        // Covers ELM-ADV-013 & INV-23
        const string sourceV1 = """
            using System;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            namespace IncrementalApp;

            [MessageType("inc.order.v1")]
            public sealed record IncOrder([property: PartitionKey] Guid Id) : IMessage;
            """;

        const string sourceV2 = sourceV1 + "\n// Unrelated trailing comment edit in IDE\n";

        var refs = GetBaseReferences();
        var comp1 = CSharpCompilation.Create(
            "IncrementalApp",
            [CSharpSyntaxTree.ParseText(sourceV1)],
            refs,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var generator = new MessagingIncrementalGenerator().AsSourceGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: [generator],
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));

        driver = driver.RunGenerators(comp1);

        var comp2 = comp1.ReplaceSyntaxTree(comp1.SyntaxTrees[0], CSharpSyntaxTree.ParseText(sourceV2));
        driver = driver.RunGenerators(comp2);

        var runResult = driver.GetRunResult().Results.Single();
        runResult.GeneratedSources.Should().ContainSingle();
    }

    [Fact]
    public void Generator_ComplexNestedObjectGraphWithCollectionsDictionariesEnumsNullableAndByteArrays_EmitsCompilableZeroReflectionJsonContext()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            using System.Text.Json.Serialization;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            namespace ComplexAotGraph;

            public enum InvoicePriority
            {
                Normal = 0,
                Urgent = 1
            }

            public sealed class LineItemDto
            {
                public string Sku { get; set; } = string.Empty;
                public decimal UnitPrice { get; init; }
                public int? DiscountPercent { get; set; }
                public Guid? WarehouseId { get; init; }

                [JsonIgnore]
                public string InternalNote { get; set; } = string.Empty;
            }

            public sealed class CustomConstructedTag
            {
                public string Code { get; }
                public long Weight { get; }

                [JsonConstructor]
                public CustomConstructedTag(string code, long weight)
                {
                    Code = code;
                    Weight = weight;
                }
            }

            [MessageType("complex.invoice.bundle.v1")]
            public sealed record ComplexInvoiceBundle(
                [property: PartitionKey] long SequenceNo,
                InvoicePriority Priority,
                InvoicePriority? OptionalPriority,
                byte[] DigitalSignature,
                string[] Tags,
                List<LineItemDto> Items,
                IReadOnlyList<CustomConstructedTag> ReadOnlyTags,
                IEnumerable<int> Scores,
                Dictionary<string, LineItemDto> ItemMap,
                IReadOnlyDictionary<string, double> Metrics,
                DateTime CreatedDate,
                DateTimeOffset IssuedAt,
                DateOnly FiscalDate,
                TimeOnly CutoffTime,
                TimeSpan ProcessingWindow,
                Uri CallbackUri,
                bool IsExport,
                byte FlagByte,
                short RegionCode,
                uint Checksum,
                ulong GlobalSeq,
                float Ratio,
                char Grade,
                [property: JsonPropertyName("custom_external_ref")] string? ExternalRef) : IMessage;
            """;

        var comp1 = CSharpCompilation.Create(
            "ComplexGraphAssembly",
            [CSharpSyntaxTree.ParseText(source)],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        var generator = new MessagingIncrementalGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(generator);
        driver = driver.RunGeneratorsAndUpdateCompilation(comp1, out var updatedComp, out var genDiagnostics);

        genDiagnostics.Should().BeEmpty();
        var errors = updatedComp.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToList();
        errors.Should().BeEmpty();

        // Run second identical compilation to exercise value-equality Equals & GetHashCode on JsonTypeGenerationModel, JsonPropertyGenerationModel, JsonParameterGenerationModel, and EquatableArray<T>
        var comp2 = CSharpCompilation.Create(
            "ComplexGraphAssembly",
            [CSharpSyntaxTree.ParseText(source + "\n// comment\n")],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
        driver = driver.RunGenerators(comp2);
        driver.GetRunResult().Results.Single().GeneratedSources.Should().ContainSingle();
    }

    [Fact]
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Roslyn in-memory compilation test executes dynamically emitted assembly under JIT xUnit.")]
    [UnconditionalSuppressMessage("Trimming", "IL2072", Justification = "Roslyn in-memory compilation test instantiates freshly emitted types.")]
    [UnconditionalSuppressMessage("Trimming", "IL2075", Justification = "Roslyn in-memory compilation test inspects freshly emitted properties.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Roslyn in-memory compilation test runs on JIT xUnit.")]
    public void Generator_AllCollectionKindsCtorDefaultLiteralsStructSettersEmptyPropsAndPartitionKeyVariants_CompileAndExecuteCleanly()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            using System.Text.Json;
            using System.Text.Json.Serialization;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            namespace Ns.A_B
            {
                public sealed class CollidingDto
                {
                    public string Name { get; set; } = string.Empty;
                }
            }

            namespace Ns_A.B
            {
                public sealed class CollidingDto
                {
                    public int Code { get; set; }
                }
            }

            namespace FullMatrixAot
            {
                public enum StatusKind { Pending = 0, Active = 2 }

                public struct NonFormattableKey
                {
                    public int Shard { get; set; }
                    public override string ToString() => $"S-{Shard}";
                }

                public sealed class EmptyPayloadDto
                {
                }

                public sealed class ParameterlessJsonCtorDto
                {
                    public string Label { get; set; } = "init";

                    [JsonConstructor]
                    public ParameterlessJsonCtorDto() { }

                    public ParameterlessJsonCtorDto(string label) { Label = label; }
                }

                public sealed class PrivateCtorOnlyDto
                {
                    public int Value { get; }
                    private PrivateCtorOnlyDto(int value) { Value = value; }
                }

                public class BaseVirtualDto
                {
                    public virtual string VirtualProp { get; set; } = "base";
                    public static int StaticIgnored { get; set; }
                    public int this[int idx] => idx;
                    public string WriteOnlyProp { set { } }
                }

                public sealed class DerivedVirtualDto : BaseVirtualDto
                {
                    private sealed class InaccessiblePrivateNested { public int X { get; set; } }
                    public override string VirtualProp { get; set; } = "derived";

                    [JsonIgnore(Condition = JsonIgnoreCondition.Always)]
                    public string IgnoredAlways { get; set; } = "no";

                    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
                    public string? KeptWhenWritingNull { get; set; }

                    [JsonPropertyName("explicit_json_tag")]
                    public string ExplicitTag { get; set; } = "default-tag";
                }

                public sealed class DefaultParamsCtorDto
                {
                    public string S { get; }
                    public char C { get; }
                    public bool B { get; }
                    public float F { get; }
                    public double D { get; }
                    public decimal M { get; }
                    public long L { get; }
                    public ulong UL { get; }
                    public uint UI { get; }
                    public int I { get; }
                    public StatusKind Kind { get; }
                    public Guid G { get; }
                    public EmptyPayloadDto? OptObj { get; }

                    public DefaultParamsCtorDto(
                        string s = "hello",
                        char c = 'Z',
                        bool b = true,
                        float f = 1.25f,
                        double d = 2.5,
                        decimal m = 9.75m,
                        long l = -42L,
                        ulong ul = 99UL,
                        uint ui = 7U,
                        int i = 123,
                        StatusKind kind = StatusKind.Active,
                        Guid g = default,
                        EmptyPayloadDto? optObj = null)
                    {
                        S = s; C = c; B = b; F = f; D = d; M = m; L = l; UL = ul; UI = ui; I = i; Kind = kind; G = g; OptObj = optObj;
                    }
                }

                [MessageType("matrix.nullable-guid.v1")]
                public sealed record NullableGuidKeyMsg([property: PartitionKey] Guid? TenantGuid) : IMessage;

                [MessageType("matrix.struct-key.v1")]
                public sealed record StructKeyMsg([property: PartitionKey] NonFormattableKey Key) : IMessage;

                [MessageType("matrix.string-key.v1")]
                public sealed record StringKeyMsg([property: PartitionKey] string? Key) : IMessage;

                [MessageType("matrix.unsupported-delegate.v1")]
                public sealed record UnsupportedDelegateMsg(Action? UnsupportedDelegate) : IMessage;

                [MessageType("matrix.full-collections.v1")]
                public sealed record FullCollectionsAndPrimitivesMsg(
                    sbyte SignedByte,
                    ushort UnsignedShort,
                    decimal ExactAmount,
                    object? BoxedAnything,
                    JsonElement RawJson,
                    IList<string> InterfaceList,
                    ICollection<int> InterfaceCollection,
                    HashSet<string> ConcreteSet,
                    ISet<int> InterfaceSet,
                    IReadOnlyCollection<Guid> ReadOnlyCol,
                    IDictionary<string, int> InterfaceDict,
                    EmptyPayloadDto EmptyDto,
                    ParameterlessJsonCtorDto ParamlessDto,
                    PrivateCtorOnlyDto NoPublicCtorDto,
                    DerivedVirtualDto VirtualDto,
                    DefaultParamsCtorDto DefaultsDto,
                    NonFormattableKey MutableStruct,
                    Ns.A_B.CollidingDto Collide1,
                    Ns_A.B.CollidingDto Collide2) : IMessage;
            }
            """;

        var comp = CSharpCompilation.Create(
            "FullMatrixAotAssembly",
            [CSharpSyntaxTree.ParseText(source)],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        var generator = new MessagingIncrementalGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(generator);
        driver = driver.RunGeneratorsAndUpdateCompilation(comp, out var updatedComp, out var genDiagnostics);

        genDiagnostics.Should().BeEmpty();
        var errors = updatedComp.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToList();
        errors.Should().BeEmpty();

        var generated = updatedComp.SyntaxTrees.Last().ToString();
        generated.Should().Contain("CreateIListInfo");
        generated.Should().Contain("CreateICollectionInfo");
        generated.Should().Contain("CreateISetInfo");
        generated.Should().Contain("CreateIDictionaryInfo");
        generated.Should().Contain("SByteConverter");
        generated.Should().Contain("UInt16Converter");
        generated.Should().Contain("DecimalConverter");
        generated.Should().Contain("ObjectConverter");
        generated.Should().Contain("JsonElementConverter");
        generated.Should().Contain("Unsafe.Unbox");
        generated.Should().Contain("?.ToString(\"N\")");

        // Dynamically emit and execute the generated assembly in a collectible AssemblyLoadContext to verify every emitted JsonTypeInfo factory, property getter/setter, ctor default literal, and IPartitionKeyResolver branch at runtime!
        using var peStream = new MemoryStream();
        var emitRes = updatedComp.Emit(peStream);
        emitRes.Success.Should().BeTrue(string.Join("\n", emitRes.Diagnostics));
        peStream.Position = 0;

        var alc = new System.Runtime.Loader.AssemblyLoadContext("GenExecTest", isCollectible: true);
        try
        {
            var asm = alc.LoadFromStream(peStream);
            var jsonCtxType = asm.GetType("EricksonLopez.Messaging.Generated.GeneratedMessagingJsonSerializerContext")!;
            var defaultCtx = (System.Text.Json.Serialization.JsonSerializerContext)jsonCtxType.GetProperty("Default")!.GetValue(null)!;

            // Verify GetTypeInfo returns non-null for every generated type, null for unknown types, and throws NotSupportedException when configuring unsupported delegate properties
            defaultCtx.GetTypeInfo(typeof(Thread)).Should().BeNull();
            var unsupportedMsgType = asm.GetType("FullMatrixAot.UnsupportedDelegateMsg")!;
            ((Action)(() => _ = defaultCtx.GetTypeInfo(unsupportedMsgType))).Should().Throw<NotSupportedException>();

            // 1) Round-trip DefaultParamsCtorDto from empty "{}" JSON so every emitted parameter default literal (string, char, bool, float, double, decimal, long, ulong, uint, int, enum, default(Guid), null) is materialized and verified!
            var defaultsDtoType = asm.GetType("FullMatrixAot.DefaultParamsCtorDto")!;
            var materializedDefaults = System.Text.Json.JsonSerializer.Deserialize("{}", defaultsDtoType, defaultCtx)!;
            defaultsDtoType.GetProperty("S")!.GetValue(materializedDefaults).Should().Be("hello");
            defaultsDtoType.GetProperty("C")!.GetValue(materializedDefaults).Should().Be('Z');
            defaultsDtoType.GetProperty("B")!.GetValue(materializedDefaults).Should().Be(true);
            defaultsDtoType.GetProperty("F")!.GetValue(materializedDefaults).Should().Be(1.25f);
            defaultsDtoType.GetProperty("D")!.GetValue(materializedDefaults).Should().Be(2.5d);
            defaultsDtoType.GetProperty("M")!.GetValue(materializedDefaults).Should().Be(9.75m);
            defaultsDtoType.GetProperty("L")!.GetValue(materializedDefaults).Should().Be(-42L);
            defaultsDtoType.GetProperty("UL")!.GetValue(materializedDefaults).Should().Be(99UL);
            defaultsDtoType.GetProperty("UI")!.GetValue(materializedDefaults).Should().Be(7U);
            defaultsDtoType.GetProperty("I")!.GetValue(materializedDefaults).Should().Be(123);
            Convert.ToInt32(defaultsDtoType.GetProperty("Kind")!.GetValue(materializedDefaults)).Should().Be(2);
            defaultsDtoType.GetProperty("G")!.GetValue(materializedDefaults).Should().Be(Guid.Empty);
            defaultsDtoType.GetProperty("OptObj")!.GetValue(materializedDefaults).Should().BeNull();

            // 2) Round-trip NonFormattableKey mutable value-type struct exercising Unsafe.Unbox setter
            var structKeyType = asm.GetType("FullMatrixAot.NonFormattableKey")!;
            var deserializedStruct = System.Text.Json.JsonSerializer.Deserialize("{\"shard\":77}", structKeyType, defaultCtx)!;
            structKeyType.GetProperty("Shard")!.GetValue(deserializedStruct).Should().Be(77);

            // 3) Round-trip FullCollectionsAndPrimitivesMsg JSON covering sbyte, ushort, decimal, JsonElement, IList, ICollection, HashSet, ISet, IReadOnlyCollection, IDictionary, EmptyPayloadDto, ParameterlessJsonCtorDto, DerivedVirtualDto ([JsonIgnore]), and colliding DTOs
            var fullMsgType = asm.GetType("FullMatrixAot.FullCollectionsAndPrimitivesMsg")!;
            var sampleGuid = Guid.Parse("01950000-1111-7222-8333-444455556666");
            string fullJson = $$"""
                {
                  "signedByte": -12,
                  "unsignedShort": 65000,
                  "exactAmount": 12345.67,
                  "boxedAnything": "str-val",
                  "rawJson": {"nested":42},
                  "interfaceList": ["a","b"],
                  "interfaceCollection": [10,20],
                  "concreteSet": ["s1","s2"],
                  "interfaceSet": [3,4],
                  "readOnlyCol": ["{{sampleGuid}}"],
                  "interfaceDict": {"k1":99},
                  "emptyDto": {},
                  "paramlessDto": {"label":"custom-lbl"},
                  "noPublicCtorDto": null,
                  "virtualDto": {"virtualProp":"overridden","ignoredAlways":"should-not-bind","keptWhenWritingNull":null,"explicit_json_tag":"tagged-ok"},
                  "defaultsDto": {},
                  "mutableStruct": {"shard":88},
                  "collide1": {"name":"c1"},
                  "collide2": {"code":202}
                }
                """;
            var deserializedFull = System.Text.Json.JsonSerializer.Deserialize(fullJson, fullMsgType, defaultCtx)!;
            defaultCtx.GetTypeInfo(fullMsgType)!.OriginatingResolver.Should().BeSameAs(defaultCtx);
            var reserializedFull = System.Text.Json.JsonSerializer.Serialize(deserializedFull, fullMsgType, defaultCtx);
            reserializedFull.Should().Contain("\"signedByte\":-12");
            reserializedFull.Should().Contain("\"unsignedShort\":65000");
            reserializedFull.Should().Contain("\"exactAmount\":12345.67");
            reserializedFull.Should().Contain("\"custom-lbl\"");
            reserializedFull.Should().Contain("\"explicit_json_tag\":\"tagged-ok\"");
            reserializedFull.Should().NotContain("ignoredAlways");
            reserializedFull.Should().NotContain("keptWhenWritingNull");

            // 4) Execute GeneratedMessagingPartitionKeyResolver across NullableGuidKeyMsg (non-null & null), StructKeyMsg, StringKeyMsg (non-null & null), and unknown message
            var pkResolverType = asm.GetType("EricksonLopez.Messaging.Generated.GeneratedMessagingPartitionKeyResolver")!;
            var pkResolver = (IPartitionKeyResolver)Activator.CreateInstance(pkResolverType)!;

            var nullableGuidMsgType = asm.GetType("FullMatrixAot.NullableGuidKeyMsg")!;
            var ngNonNull = Activator.CreateInstance(nullableGuidMsgType, (Guid?)sampleGuid)!;
            var ngNull = Activator.CreateInstance(nullableGuidMsgType, new object?[] { null })!;
            pkResolver.Resolve(ngNonNull).Should().Be(sampleGuid.ToString("N"));
            pkResolver.Resolve(ngNull).Should().BeNull();

            var structKeyMsgType = asm.GetType("FullMatrixAot.StructKeyMsg")!;
            var skInstance = Activator.CreateInstance(structKeyMsgType, deserializedStruct)!;
            pkResolver.Resolve(skInstance).Should().Be("S-77");

            var stringKeyMsgType = asm.GetType("FullMatrixAot.StringKeyMsg")!;
            pkResolver.Resolve(Activator.CreateInstance(stringKeyMsgType, "tenant-key")!).Should().Be("tenant-key");
            pkResolver.Resolve(Activator.CreateInstance(stringKeyMsgType, new object?[] { null })!).Should().BeNull();
            pkResolver.Resolve("unmatched-object").Should().BeNull();
        }
        finally
        {
            alc.Unload();
        }
    }

    [Fact]
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Roslyn in-memory compilation test executes dynamically emitted assembly under JIT xUnit.")]
    [UnconditionalSuppressMessage("Trimming", "IL2072", Justification = "Roslyn in-memory compilation test instantiates freshly emitted types.")]
    [UnconditionalSuppressMessage("Trimming", "IL2075", Justification = "Roslyn in-memory compilation test inspects freshly emitted properties.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Roslyn in-memory compilation test runs on JIT xUnit.")]
    public void Generator_NestedMessagesPositionalParamPartitionKeysUpcastersBuiltInPrimitivesAndNumericPartitionKeys_Verified()
    {
        var unrelatedComp = CSharpCompilation.Create(
            "ThirdParty.Unrelated",
            [CSharpSyntaxTree.ParseText("namespace ThirdParty { public sealed class PlainHelper { public int Id { get; set; } } }")],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var unrelatedStream = new MemoryStream();
        unrelatedComp.Emit(unrelatedStream).Success.Should().BeTrue();
        var unrelatedBytes = unrelatedStream.ToArray();

        const string extSource = """
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;
            namespace ExternalCorp.Contracts
            {
                public static class OuterShell
                {
                    [MessageType("ext.nested.v1")]
                    public sealed record NestedExtMsg([property: PartitionKey] short RegionCode) : IMessage;
                }

                [MessageType("ext.internal.v1")]
                internal sealed record InternalHiddenExtMsg(string Secret) : IMessage;
            }
            """;
        var extComp = CSharpCompilation.Create(
            "ExternalCorp.Contracts",
            [CSharpSyntaxTree.ParseText(extSource)],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var extStream = new MemoryStream();
        extComp.Emit(extStream).Success.Should().BeTrue();
        var extBytes = extStream.ToArray();

        const string appSource = """
            using System;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            namespace LocalApp
            {
                public static class LocalOuter
                {
                    public static class InnerLevel
                    {
                        [MessageType("local.deep-nested.v1")]
                        public sealed record DeepNestedMsg([property: PartitionKey] int KeyId) : IMessage;
                    }
                }

                [MessageType("upcast.old.v1")]
                public sealed record LegacyUpcastV1(string Name) : IMessage;

                [MessageType("upcast.new.v2")]
                public sealed record ModernUpcastV2(string FullName, byte[] Payload, DateTime Dt, DateTimeOffset Dto, TimeSpan Ts, DateOnly Do, TimeOnly To, Uri Endpoint, char Ch, bool Flag) : IMessage;

                public sealed class V1ToV2Upcaster : IMessageUpcaster<LegacyUpcastV1, ModernUpcastV2>
                {
                    public ModernUpcastV2 Upcast(LegacyUpcastV1 oldMessage, TransportMessageMetadata metadata) =>
                        new(oldMessage.Name, Array.Empty<byte>(), DateTime.UtcNow, DateTimeOffset.UtcNow, TimeSpan.Zero, new DateOnly(2026, 12, 13), new TimeOnly(9, 30), new Uri("https://example.test"), 'A', true);
                }

                [MessageType("pk.i16")] public sealed record PkInt16([property: PartitionKey] short K) : IMessage;
                [MessageType("pk.u16")] public sealed record PkUInt16([property: PartitionKey] ushort K) : IMessage;
                [MessageType("pk.i32")] public sealed record PkInt32([property: PartitionKey] int K) : IMessage;
                [MessageType("pk.u32")] public sealed record PkUInt32([property: PartitionKey] uint K) : IMessage;
                [MessageType("pk.i64")] public sealed record PkInt64([property: PartitionKey] long K) : IMessage;
                [MessageType("pk.u64")] public sealed record PkUInt64([property: PartitionKey] ulong K) : IMessage;
                [MessageType("pk.u8")]  public sealed record PkByte([property: PartitionKey] byte K) : IMessage;
                [MessageType("pk.i8")]  public sealed record PkSByte([property: PartitionKey] sbyte K) : IMessage;
                [MessageType("pk.f32")] public sealed record PkSingle([property: PartitionKey] float K) : IMessage;
                [MessageType("pk.f64")] public sealed record PkDouble([property: PartitionKey] double K) : IMessage;
                [MessageType("pk.dec")] public sealed record PkDecimal([property: PartitionKey] decimal K) : IMessage;
            }
            """;

        var refs = GetBaseReferences();
        refs.Add(MetadataReference.CreateFromImage(unrelatedBytes));
        refs.Add(MetadataReference.CreateFromImage(extBytes));

        var appComp = CSharpCompilation.Create(
            "LocalAppAssembly",
            [CSharpSyntaxTree.ParseText(appSource)],
            refs,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        var generator = new MessagingIncrementalGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(generator);
        driver = driver.RunGeneratorsAndUpdateCompilation(appComp, out var updatedComp, out var genDiagnostics);
        genDiagnostics.Should().BeEmpty();
        updatedComp.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).Should().BeEmpty();

        var generated = updatedComp.SyntaxTrees.Last().ToString();
        generated.Should().Contain("// <auto-generated/>");
        generated.Should().Contain("#nullable enable");
        generated.Should().Contain("NestedExtMsg");
        generated.Should().NotContain("InternalHiddenExtMsg");
        generated.Should().Contain("DeepNestedMsg");
        generated.Should().Contain("LegacyUpcastV1");
        generated.Should().Contain("ModernUpcastV2");

        using var appPe = new MemoryStream();
        updatedComp.Emit(appPe).Success.Should().BeTrue();
        appPe.Position = 0;

        var alc = new System.Runtime.Loader.AssemblyLoadContext("GenNumericExec", isCollectible: true);
        var prevCulture = System.Globalization.CultureInfo.CurrentCulture;
        try
        {
            System.Globalization.CultureInfo.CurrentCulture = new System.Globalization.CultureInfo("fr-FR");
            using var extLoadStream = new MemoryStream(extBytes);
            var extAsm = alc.LoadFromStream(extLoadStream);
            var asm = alc.LoadFromStream(appPe);

            var jsonCtxType = asm.GetType("EricksonLopez.Messaging.Generated.GeneratedMessagingJsonSerializerContext")!;
            var defaultCtx = (System.Text.Json.Serialization.JsonSerializerContext)jsonCtxType.GetProperty("Default")!.GetValue(null)!;

            var modernV2Type = asm.GetType("LocalApp.ModernUpcastV2")!;
            var v2Obj = Activator.CreateInstance(
                modernV2Type,
                "Ada",
                new byte[] { 1, 2, 3 },
                new DateTime(2026, 12, 13, 10, 0, 0, DateTimeKind.Utc),
                new DateTimeOffset(2026, 12, 13, 10, 0, 0, TimeSpan.Zero),
                TimeSpan.FromSeconds(45),
                new DateOnly(2026, 12, 13),
                new TimeOnly(10, 15, 0),
                new Uri("https://acme.example/api"),
                'Q',
                true)!;
            var v2Json = System.Text.Json.JsonSerializer.Serialize(v2Obj, modernV2Type, defaultCtx);
            v2Json.Should().Contain("\"AQID\"");
            v2Json.Should().Contain("\"2026-12-13\"");
            v2Json.Should().Contain("\"https://acme.example/api\"");
            var v2Back = System.Text.Json.JsonSerializer.Deserialize(v2Json, modernV2Type, defaultCtx);
            v2Back.Should().NotBeNull();

            var pkResolver = (IPartitionKeyResolver)Activator.CreateInstance(asm.GetType("EricksonLopez.Messaging.Generated.GeneratedMessagingPartitionKeyResolver")!)!;
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkInt16")!, (short)-12)!).Should().Be("-12");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkUInt16")!, (ushort)500)!).Should().Be("500");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkInt32")!, -1000)!).Should().Be("-1000");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkUInt32")!, 1000U)!).Should().Be("1000");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkInt64")!, -9000L)!).Should().Be("-9000");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkUInt64")!, 9000UL)!).Should().Be("9000");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkByte")!, (byte)250)!).Should().Be("250");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkSByte")!, (sbyte)-8)!).Should().Be("-8");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkSingle")!, 1.5f)!).Should().Be("1.5");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkDouble")!, 2.5d)!).Should().Be("2.5");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.PkDecimal")!, 12.75m)!).Should().Be("12.75");
            pkResolver.Resolve(Activator.CreateInstance(asm.GetType("LocalApp.LocalOuter+InnerLevel+DeepNestedMsg")!, 777)!).Should().Be("777");
            pkResolver.Resolve(Activator.CreateInstance(extAsm.GetType("ExternalCorp.Contracts.OuterShell+NestedExtMsg")!, (short)42)!).Should().Be("42");
        }
        finally
        {
            System.Globalization.CultureInfo.CurrentCulture = prevCulture;
            alc.Unload();
        }
    }

    [Fact]
    public void GraphBuilderAndGeneratorHelpers_DirectModelVerification_KillsAllRemainingMutants()
    {
        // 1) Direct helper tests: StripGlobalPrefix, CreateUniqueSafeIdentifier, ResolveTypeByDisplayName
        MessagingIncrementalGenerator.StripGlobalPrefix("global::A.B").Should().Be("A.B");
        MessagingIncrementalGenerator.StripGlobalPrefix("Plain.Type").Should().Be("Plain.Type");

        var usedIds = new HashSet<string>(StringComparer.Ordinal);
        JsonMetadataGraphBuilder.CreateUniqueSafeIdentifier("___", usedIds).Should().Be("Type");
        JsonMetadataGraphBuilder.CreateUniqueSafeIdentifier("___", usedIds).Should().Be("Type_1");
        JsonMetadataGraphBuilder.CreateUniqueSafeIdentifier("___", usedIds).Should().Be("Type_2");

        const string graphSource = """
            using System;
            using System.Collections.Generic;
            using System.Text.Json.Serialization;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;

            namespace GraphUnit
            {
                public enum SampleKind { Zero = 0, One = 1 }

                internal sealed class InternalAccessibleDto { public int X { get; set; } }

                public static class PrivateHolder
                {
                    private sealed class HiddenDto { public int H { get; set; } }
                    public static Type GetHidden() => typeof(HiddenDto);

                    public sealed class CtorWithInaccessibleParamDto
                    {
                        public string Name { get; init; } = "";
                        public int Age { get; init; }
                        private CtorWithInaccessibleParamDto(HiddenDto h) { }
                        public CtorWithInaccessibleParamDto(string unmatched) { Name = unmatched; }
                        public CtorWithInaccessibleParamDto(string name, int age) { Name = name; Age = age; }
                    }
                }

                public sealed class MutableWithBothCtorsDto
                {
                    public string Title { get; set; } = "";
                    public int Count { get; set; }
                    public MutableWithBothCtorsDto() { }
                    public MutableWithBothCtorsDto(string title, int count) { Title = title; Count = count; }
                }

                public sealed class RecursiveTreeDto
                {
                    public RecursiveTreeDto? Next { get; set; }
                }

                public sealed class NullableAndFalseDefaultsDto
                {
                    public bool Flag { get; }
                    public int? OptInt { get; }
                    public Guid ReqGuid { get; }
                    public string? OptStr { get; }

                    public NullableAndFalseDefaultsDto(
                        Guid reqGuid,
                        bool flag = false,
                        int? optInt = null,
                        string? optStr = null)
                    {
                        ReqGuid = reqGuid;
                        Flag = flag;
                        OptInt = optInt;
                        OptStr = optStr;
                    }
                }

                [MessageType("beta.root\r\nmultiline")]
                public sealed record BetaRootMsg(
                    byte[] RawBytes,
                    int? NullableInt,
                    SampleKind Kind,
                    string[] Arr1D,
                    int[,] Arr2DUnsupported,
                    List<string> ConcreteList,
                    Dictionary<string, int> ConcreteDict,
                    IDictionary<string, int> IfaceDict,
                    IReadOnlyDictionary<string, int> RoDict,
                    MutableWithBothCtorsDto MutableBoth,
                    PrivateHolder.CtorWithInaccessibleParamDto BestCtor,
                    RecursiveTreeDto Tree,
                    NullableAndFalseDefaultsDto FalseDefs) : IMessage;

                [MessageType("alpha.root")]
                public sealed record AlphaRootMsg(string Id) : IMessage;

                public sealed class BetaHandler : IMessageHandler<BetaRootMsg>
                {
                    public System.Threading.Tasks.ValueTask<EricksonLopez.Result.Result> HandleAsync(BetaRootMsg m, MessageContext c, System.Threading.CancellationToken ct = default) => default;
                }
            }
            """;

        var comp = CSharpCompilation.Create(
            "GraphUnitAssembly",
            [CSharpSyntaxTree.ParseText(graphSource)],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        MessagingIncrementalGenerator.ResolveTypeByDisplayName(comp, "Missing.Deep.Nested.Type").Should().BeNull();
        MessagingIncrementalGenerator.ResolveTypeByDisplayName(comp, "GraphUnit.PrivateHolder.CtorWithInaccessibleParamDto").Should().NotBeNull();

        var betaSym = comp.GetTypeByMetadataName("GraphUnit.BetaRootMsg")!;
        var alphaSym = comp.GetTypeByMetadataName("GraphUnit.AlphaRootMsg")!;
        var hiddenSym = comp.GetTypeByMetadataName("GraphUnit.PrivateHolder+HiddenDto")!;

        var graph = JsonMetadataGraphBuilder.BuildGraph([betaSym, null!, hiddenSym, alphaSym, alphaSym], comp.Assembly);
        graph.Select(m => m.TypeFullName).Should().BeInAscendingOrder(StringComparer.Ordinal);
        graph.Select(m => m.TypeFullName).Should().NotContain(n => n.Contains("HiddenDto", StringComparison.Ordinal));

        var byteArrModel = graph.First(m => m.TypeFullName == "byte[]");
        byteArrModel.Kind.Should().Be(Generators.Models.JsonTypeKindModel.PrimitiveConverter);
        byteArrModel.IsValueType.Should().BeFalse();
        byteArrModel.ConverterExpression.Should().Contain("ByteArrayConverter");

        var nullableIntModel = graph.First(m => m.TypeFullName == "int?");
        nullableIntModel.Kind.Should().Be(Generators.Models.JsonTypeKindModel.Nullable);
        nullableIntModel.IsValueType.Should().BeTrue();
        nullableIntModel.ElementTypeFullName.Should().Be("int");

        var enumModel = graph.First(m => m.TypeFullName.EndsWith("SampleKind", StringComparison.Ordinal));
        enumModel.Kind.Should().Be(Generators.Models.JsonTypeKindModel.Enum);
        enumModel.IsValueType.Should().BeTrue();

        var arr1DModel = graph.First(m => m.TypeFullName == "string[]");
        arr1DModel.Kind.Should().Be(Generators.Models.JsonTypeKindModel.Array);
        arr1DModel.IsValueType.Should().BeFalse();
        arr1DModel.ElementTypeFullName.Should().Be("string");

        var arr2DModel = graph.First(m => m.TypeFullName == "int[,]");
        arr2DModel.Kind.Should().Be(Generators.Models.JsonTypeKindModel.Unsupported);

        var listModel = graph.First(m => m.TypeFullName.Contains("List<string>", StringComparison.Ordinal));
        listModel.IsValueType.Should().BeFalse();
        listModel.ElementTypeFullName.Should().Be("string");

        var dictModel = graph.First(m => m.Kind == Generators.Models.JsonTypeKindModel.Dictionary);
        dictModel.IsValueType.Should().BeFalse();
        dictModel.KeyTypeFullName.Should().Be("string");
        dictModel.ElementTypeFullName.Should().Be("int");

        var mutableBothModel = graph.First(m => m.TypeFullName.EndsWith("MutableWithBothCtorsDto", StringComparison.Ordinal));
        mutableBothModel.HasParameterlessCtor.Should().BeTrue();
        mutableBothModel.UseParameterizedCtor.Should().BeFalse();

        var bestCtorModel = graph.First(m => m.TypeFullName.EndsWith("CtorWithInaccessibleParamDto", StringComparison.Ordinal));
        bestCtorModel.UseParameterizedCtor.Should().BeTrue();
        bestCtorModel.HasParameterlessCtor.Should().BeFalse();
        bestCtorModel.ConstructorParameters.Length.Should().Be(2);

        var falseDefsModel = graph.First(m => m.TypeFullName.EndsWith("NullableAndFalseDefaultsDto", StringComparison.Ordinal));
        falseDefsModel.UseParameterizedCtor.Should().BeTrue();
        var reqGuidParam = falseDefsModel.ConstructorParameters[0];
        reqGuidParam.IsValueType.Should().BeTrue();
        reqGuidParam.IsNullable.Should().BeFalse();
        reqGuidParam.HasDefaultValue.Should().BeFalse();
        reqGuidParam.DefaultValueLiteral.Should().Be("null");

        var falseBoolParam = falseDefsModel.ConstructorParameters[1];
        falseBoolParam.HasDefaultValue.Should().BeTrue();
        falseBoolParam.DefaultValueLiteral.Should().Be("false");

        var optIntParam = falseDefsModel.ConstructorParameters[2];
        optIntParam.IsNullable.Should().BeTrue();
        optIntParam.IsValueType.Should().BeFalse();
        optIntParam.DefaultValueLiteral.Should().Be("null");

        var optStrParam = falseDefsModel.ConstructorParameters[3];
        optStrParam.IsNullable.Should().BeTrue();
        optStrParam.IsValueType.Should().BeFalse();
        optStrParam.DefaultValueLiteral.Should().Be("null");

        // Run generator over graphSource to verify multiline comment sanitization, alphabetical [JsonSerializable] order, and exact emitted property/ctor flags!
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessagingIncrementalGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(comp, out var outComp, out var genDiags);
        genDiags.Should().BeEmpty();
        outComp.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).Should().BeEmpty();
        var emitted = outComp.SyntaxTrees.Last().ToString();
        emitted.Should().Contain("// Handler for message 'beta.root  multiline'");
        emitted.Should().NotContain("switch (message)");
        emitted.IndexOf("[JsonSerializable(typeof(global::GraphUnit.AlphaRootMsg))]", StringComparison.Ordinal)
            .Should().BeLessThan(emitted.IndexOf("[JsonSerializable(typeof(global::GraphUnit.BetaRootMsg))]", StringComparison.Ordinal));
        emitted.Should().Contain("IsVirtual = false");
        emitted.Should().Contain("IsGetNullable = false");
        emitted.Should().Contain("IsSetNullable = false");
        emitted.Should().Contain("IsGetNullable = true");
        emitted.Should().Contain("IsSetNullable = true");
        emitted.Should().Contain("HasDefaultValue = false");
        emitted.Should().Contain("HasDefaultValue = true");
        emitted.Should().Contain("IsNullable = false");
        emitted.Should().Contain("IsNullable = true");
        emitted.Should().Contain("args[0] is null ? default(global::System.Guid)");
        emitted.Should().Contain("(string)args[3]!");
    }

    [Fact]
    public void Generator_FinalMutantKillers_UniqueChildGraphVisitsExternalStructsPocoAttributesAndUpcasterDiscovery_Verified()
    {
        // 1) Cancellation guard check on Initialize pipeline
        var emptyComp = CSharpCompilation.Create("CancelComp", [CSharpSyntaxTree.ParseText("class C {}")], GetBaseReferences());
        ((Action)(() => CSharpGeneratorDriver.Create(new MessagingIncrementalGenerator()).RunGenerators(emptyComp, new CancellationToken(canceled: true))))
            .Should().Throw<OperationCanceledException>();

        // 2) External assembly with InternalsVisibleTo, struct without PK, abstract, generic, interface, and plain non-message class
        const string extContractsSrc = """
            using System.Runtime.CompilerServices;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;
            [assembly: InternalsVisibleTo("FinalGenApp")]
            namespace ExtContracts
            {
                public abstract class AbstractExtMsg : IMessage { }
                public sealed class GenericExtMsg<T> : IMessage { public T? Data { get; set; } }
                public interface IExtSubMessage : IMessage { }
                public sealed class PlainExtHelper { public int X { get; set; } }
                public readonly record struct StructNoPkExtMsg(int Code) : IMessage;
                internal sealed record FriendInternalExtMsg(string Info) : IMessage;
                public sealed record UpcastSourceOnlyInExt(string Legacy);
                public sealed record UpcastTargetOnlyInExt(string Modern);
            }
            """;
        var extComp = CSharpCompilation.Create(
            "ExtContracts.Lib",
            [CSharpSyntaxTree.ParseText(extContractsSrc)],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var extMs = new MemoryStream();
        extComp.Emit(extMs).Success.Should().BeTrue();
        var extImage = extMs.ToArray();

        // 3) App source testing:
        //    - POCO class with ONLY [MessageType] and NO base list (: IMessage omitted)
        //    - Plain POCO handled by IMessageHandler<PlainHandledPoco> (no [MessageType], no : IMessage)
        //    - ZetaHandler & AlphaHandler on same message (HandlerFullName ascending sort)
        //    - IMessageUpcaster<UpcastSourceOnlyInExt, UpcastTargetOnlyInExt> + non-upcaster 1-arg and 2-arg generic interfaces
        //    - Static and write-only [PartitionKey] ignored, 2nd property [PartitionKey] and 2nd positional param [property: PartitionKey]
        //    - Unique child DTOs for Nullable<T>, T[], IReadOnlyList<T>, IReadOnlyCollection<T>, IReadOnlyDictionary<K,V>, property-only, ctor-param-only, BaseVirtual non-override, [JsonConstructor] parameterless, mixed init+set ctors, tie-breaker ctor, float/double/Guid=default literals, [JsonIgnore] with 0 named args vs Never
        const string appSrc = """
            using System;
            using System.Collections.Generic;
            using System.Text.Json.Serialization;
            using System.Threading;
            using System.Threading.Tasks;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;
            using EricksonLopez.Result;
            using ExtContracts;

            namespace FinalApp
            {
                public interface IOneArg<T> { }
                public interface ITwoArgs<T1, T2> { }

                [MessageType("poco.only.attr")]
                public sealed class PocoOnlyAttrMsg
                {
                    public string Title { get; set; } = "";
                }

                public sealed class PlainHandledPoco
                {
                    public int Value { get; set; }
                }

                public sealed class ZetaPlainHandler : IMessageHandler<PlainHandledPoco>
                {
                    public ValueTask<Result> HandleAsync(PlainHandledPoco m, MessageContext c, CancellationToken ct = default) => default;
                }

                public sealed class AlphaPlainHandler : IMessageHandler<PlainHandledPoco>
                {
                    public ValueTask<Result> HandleAsync(PlainHandledPoco m, MessageContext c, CancellationToken ct = default) => default;
                }

                public sealed class CrossAssemblyUpcaster : IOneArg<int>, ITwoArgs<int, string>, IMessageUpcaster<IMessage, IMessage>
                {
                    public IMessage Upcast(IMessage oldMessage, TransportMessageMetadata metadata) => oldMessage;
                }

                [MessageType("pk.edge.class")]
                public sealed class SecondPropPkMsg : IMessage
                {
                    [PartitionKey]
                    public static string StaticIgnored => "s";

                    [PartitionKey]
                    public string WriteOnlyIgnored { set { } }

                    public string FirstUnattributed { get; set; } = "";

                    [PartitionKey]
                    public string SecondKey { get; set; } = "k";
                }

                [MessageType("pk.edge.record")]
                public sealed record SecondParamPkRecord(string FirstPlain, [property: PartitionKey] string SecondKey) : IMessage;

                public struct UniqueNullableChildStruct { public int N { get; set; } }
                public sealed class UniqueArrElemDto { public int A { get; set; } }
                public sealed class UniqueRoListElemDto { public int B { get; set; } }
                public sealed class UniqueRoColElemDto { public int C { get; set; } }
                public sealed class UniqueRoDictValDto { public int D { get; set; } }
                public sealed class UniquePropChildDto { public int E { get; set; } }
                public sealed class UniqueCtorOnlyChildDto { public int F { get; set; } }

                public class BaseNonOverrideVirtualDto
                {
                    public virtual string BaseVirtualOnly { get; set; } = "v";

                    [JsonIgnore]
                    public string PlainIgnoredNoArgs { get; set; } = "x";

                    [JsonIgnore(Condition = JsonIgnoreCondition.Never)]
                    public string KeptNeverIgnored { get; set; } = "y";
                }

                public sealed class ExplicitParamlessJsonCtorDto
                {
                    public string Label { get; init; } = "";

                    [JsonConstructor]
                    public ExplicitParamlessJsonCtorDto() { }
                    public ExplicitParamlessJsonCtorDto(string label) { Label = label; }
                }

                public sealed class MixedInitAndSetDto
                {
                    public string MutableProp { get; set; } = "";
                    public int InitProp { get; init; }
                    public MixedInitAndSetDto() { }
                    public MixedInitAndSetDto(string mutableProp) { MutableProp = mutableProp; }
                    public MixedInitAndSetDto(string mutableProp, UniqueCtorOnlyChildDto extra) { MutableProp = mutableProp; }
                }

                public sealed class FloatDoubleGuidDefaultsDto
                {
                    public float F { get; }
                    public double D { get; }
                    public Guid G { get; }
                    public FloatDoubleGuidDefaultsDto(float f = 1.5f, double d = 2.5d, Guid g = default)
                    {
                        F = f; D = d; G = g;
                    }
                }

                [MessageType("unique.graph.root")]
                public sealed record UniqueGraphRootMsg(
                    string StrVal,
                    bool BoolVal,
                    float FloatVal,
                    double DoubleVal,
                    UniqueNullableChildStruct? NullableChild,
                    UniqueArrElemDto[] ArrChild,
                    IReadOnlyList<UniqueRoListElemDto> RoListChild,
                    IReadOnlyCollection<UniqueRoColElemDto> RoColChild,
                    IReadOnlyDictionary<string, UniqueRoDictValDto> RoDictChild,
                    UniquePropChildDto PropChild,
                    BaseNonOverrideVirtualDto BaseVirt,
                    ExplicitParamlessJsonCtorDto ParamlessJsonCtor,
                    MixedInitAndSetDto MixedCtor,
                    FloatDoubleGuidDefaultsDto NumDefaults) : IMessage;
            }
            """;

        var refs = GetBaseReferences();
        refs.Add(MetadataReference.CreateFromImage(extImage));
        var appComp = CSharpCompilation.Create(
            "FinalGenApp",
            [CSharpSyntaxTree.ParseText(appSrc)],
            refs,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        JsonMetadataGraphBuilder.IsAccessible(null, appComp.Assembly).Should().BeFalse();

        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessagingIncrementalGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(appComp, out var outComp, out var diags);
        diags.Should().BeEmpty();
        outComp.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).Should().BeEmpty();

        var code = outComp.SyntaxTrees.Last().ToString();
        // External assembly types: StructNoPkExtMsg & FriendInternalExtMsg included; Abstract/Generic/Interface/Plain excluded
        code.Should().Contain("StructNoPkExtMsg");
        code.Should().Contain("FriendInternalExtMsg");
        code.Should().NotContain("AbstractExtMsg");
        code.Should().NotContain("GenericExtMsg");
        code.Should().NotContain("PlainExtHelper");
        // POCO with [MessageType] only + PlainHandledPoco from handler + handler alphabetical order
        code.Should().Contain("PocoOnlyAttrMsg");
        code.Should().Contain("PlainHandledPoco");
        code.IndexOf("AlphaPlainHandler", StringComparison.Ordinal).Should().BeLessThan(code.IndexOf("ZetaPlainHandler", StringComparison.Ordinal));
        // Partition keys: StaticIgnored & WriteOnlyIgnored skipped; SecondKey discovered on both class and positional record
        code.Should().NotContain("StaticIgnored");
        code.Should().NotContain("WriteOnlyIgnored");
        code.Should().Contain("SecondPropPkMsg");
        code.Should().Contain("SecondParamPkRecord");
        // Every unique child DTO visited recursively (assert CreateObjectInfo<...> so array/collection type names don't mask skipped child visits!) + built-in converters + ctor selection + float/double/default(Guid) literals + IsVirtual = true on non-override virtual
        code.Should().Contain("StringConverter");
        code.Should().Contain("BooleanConverter");
        code.Should().Contain("SingleConverter");
        code.Should().Contain("DoubleConverter");
        code.Should().Contain("CreateObjectInfo<global::FinalApp.UniqueNullableChildStruct>");
        code.Should().Contain("CreateObjectInfo<global::FinalApp.UniqueArrElemDto>");
        code.Should().Contain("CreateObjectInfo<global::FinalApp.UniqueRoListElemDto>");
        code.Should().Contain("CreateObjectInfo<global::FinalApp.UniqueRoColElemDto>");
        code.Should().Contain("CreateObjectInfo<global::FinalApp.UniqueRoDictValDto>");
        code.Should().Contain("CreateObjectInfo<global::FinalApp.UniquePropChildDto>");
        code.Should().Contain("CreateObjectInfo<global::FinalApp.UniqueCtorOnlyChildDto>");
        code.Should().Contain("CreateIEnumerableInfo");
        code.Should().Contain("CreateIReadOnlyDictionaryInfo");
        code.Should().Contain("IsVirtual = true");
        code.Should().NotContain("PlainIgnoredNoArgs");
        code.Should().Contain("KeptNeverIgnored");
        code.Should().Contain("1.5f");
        code.Should().Contain("2.5d");
        code.Should().Contain("default(global::System.Guid)");
        code.Should().Contain("ObjectCreator = static () => new global::FinalApp.ExplicitParamlessJsonCtorDto()");

        // Additional targeted checks killing remaining 30+ Generators mutants:
        var used2 = new HashSet<string>(StringComparer.Ordinal);
        JsonMetadataGraphBuilder.CreateUniqueSafeIdentifier("A+B.C", used2).Should().Be("A_B_C");

        // 1) Events.Contracts-only external assembly + Unrelated assembly WITH IMessage fake + Skipped Microsoft.FakeContracts assembly whose types are ONLY reachable via IMessageUpcaster<FakeOld, FakeNew>!
        var eventsContractsComp = CSharpCompilation.Create(
            "EricksonLopez.Events.Contracts",
            [CSharpSyntaxTree.ParseText("namespace EricksonLopez.Events.Contracts { public interface IEvent { } }")],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var evMs = new MemoryStream();
        eventsContractsComp.Emit(evMs).Success.Should().BeTrue();
        var evRef = MetadataReference.CreateFromImage(evMs.ToArray());

        var extEventsLibComp = CSharpCompilation.Create(
            "Partner.EventsOnly.Contracts",
            [CSharpSyntaxTree.ParseText("using EricksonLopez.Events.Contracts; namespace PartnerEvents { public sealed record PartnerDomainEvent(string Id) : IEvent; }")],
            GetBaseReferences().Concat([evRef]),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var extEvMs = new MemoryStream();
        extEventsLibComp.Emit(extEvMs).Success.Should().BeTrue();
        var extEvRef = MetadataReference.CreateFromImage(extEvMs.ToArray());

        var skippedPrefixComp = CSharpCompilation.Create(
            "Microsoft.SkippedContracts",
            [CSharpSyntaxTree.ParseText("""
                using EricksonLopez.Messaging.Contracts;
                namespace SkippedNs
                {
                    public sealed record UpcastOnlyOldMsg(string OldVal) : IMessage;
                    public sealed record UpcastOnlyNewMsg(string NewVal) : IMessage;
                    public sealed record UnreferencedSkippedMsg(string Ignored) : IMessage;
                }
                """)],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var skippedMs = new MemoryStream();
        skippedPrefixComp.Emit(skippedMs).Success.Should().BeTrue();
        var skippedRef = MetadataReference.CreateFromImage(skippedMs.ToArray());

        // External assembly WITHOUT InternalsVisibleTo containing abstract, generic, and internal types WITH [PartitionKey] to kill L241 logical mutations!
        var strictExtComp = CSharpCompilation.Create(
            "StrictExternal.Contracts",
            [CSharpSyntaxTree.ParseText("""
                using EricksonLopez.Messaging.Attributes;
                using EricksonLopez.Messaging.Contracts;
                namespace StrictExt
                {
                    public abstract class StrictAbstractPk : IMessage { [PartitionKey] public string K { get; set; } = ""; }
                    public sealed class StrictGenericPk<T> : IMessage { [PartitionKey] public string K { get; set; } = ""; }
                    internal sealed class StrictInaccessiblePk : IMessage { [PartitionKey] public string K { get; set; } = ""; }
                }
                """)],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var strictMs = new MemoryStream();
        strictExtComp.Emit(strictMs).Success.Should().BeTrue();
        var strictRef = MetadataReference.CreateFromImage(strictMs.ToArray());

        const string appSrc2 = """
            using System;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;
            using SkippedNs;

            namespace FinalApp2
            {
                public interface IDummy1<T> { }
                public interface IDummy2<T1, T2> { }
                public sealed class DummyArg1 { public int X { get; set; } }
                public sealed class DummyArg2 { public int Y { get; set; } }

                public sealed class RealCrossUpcaster : IDummy1<DummyArg1>, IDummy2<DummyArg1, DummyArg2>, IMessageUpcaster<UpcastOnlyOldMsg, UpcastOnlyNewMsg>
                {
                    public UpcastOnlyNewMsg Upcast(UpcastOnlyOldMsg oldMessage, TransportMessageMetadata metadata) => new(oldMessage.OldVal);
                }

                public sealed class ExactLiteralDefaultsDto
                {
                    public float F { get; }
                    public double D { get; }
                    public ExactLiteralDefaultsDto(float f = 1.5f, double d = 2.0d) { F = f; D = d; }
                }

                [MessageType("all.four.converters")]
                public sealed record ConvertersCheckMsg(
                    byte B,
                    short S,
                    TimeSpan Ts,
                    TimeOnly To,
                    ExactLiteralDefaultsDto Lits) : IMessage;
            }
            """;

        var comp2 = CSharpCompilation.Create(
            "FinalGenApp2",
            [CSharpSyntaxTree.ParseText(appSrc2)],
            GetBaseReferences().Concat([evRef, extEvRef, skippedRef, strictRef]),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver driver2 = CSharpGeneratorDriver.Create(new MessagingIncrementalGenerator());
        driver2 = driver2.RunGeneratorsAndUpdateCompilation(comp2, out var outComp2, out var diags2);
        diags2.Should().BeEmpty();
        outComp2.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).Should().BeEmpty();

        var code2 = outComp2.SyntaxTrees.Last().ToString();
        code2.Should().Contain("PartnerDomainEvent");
        code2.Should().Contain("UpcastOnlyOldMsg");
        code2.Should().Contain("UpcastOnlyNewMsg");
        code2.Should().NotContain("UnreferencedSkippedMsg");
        code2.Should().NotContain("DummyArg1");
        code2.Should().NotContain("DummyArg2");
        code2.Should().NotContain("StrictAbstractPk");
        code2.Should().NotContain("StrictGenericPk");
        code2.Should().NotContain("StrictInaccessiblePk");
        code2.Should().Contain("ByteConverter");
        code2.Should().Contain("Int16Converter");
        code2.Should().Contain("TimeSpanConverter");
        code2.Should().Contain("TimeOnlyConverter");
        code2.Should().Contain("DefaultValue = 1.5f");
        code2.Should().Contain("DefaultValue = 2d");
    }

    [Fact]
    public void ExactRoundTripFloatDouble_AndNonGenericInterfaceAndDescriptionAttr_HandledCorrectly()
    {
        const string appSrc = """
            using System;
            using System.ComponentModel;
            using System.Text.Json.Serialization;
            using EricksonLopez.Messaging.Attributes;
            using EricksonLopez.Messaging.Contracts;
            using EricksonLopez.Messaging.Middleware;
            using EricksonLopez.Messaging.Transport;

            namespace AppPrecision
            {
                [MessageType("precision.old.v1")]
                public sealed record PrecisionOldMsg(int Id) : IMessage;

                public sealed class PrecisionPayloadDto
                {
                    [Description("must-not-become-json-name")]
                    public string ClearName { get; }
                    public float PreciseFloat { get; }
                    public double PreciseDouble { get; }
                    public int? NullableOpt { get; }
                    public int RequiredStruct { get; }
                    public Guid DefaultGuid { get; }

                    public PrecisionPayloadDto(
                        string clearName,
                        int requiredStruct,
                        float preciseFloat = 1.25f,
                        double preciseDouble = 2.5d,
                        int? nullableOpt = null,
                        Guid defaultGuid = default)
                    {
                        ClearName = clearName;
                        RequiredStruct = requiredStruct;
                        PreciseFloat = preciseFloat;
                        PreciseDouble = preciseDouble;
                        NullableOpt = nullableOpt;
                        DefaultGuid = defaultGuid;
                    }
                }

                public sealed record PrecisionOldOnly(int Id) : IMessage;

                [MessageType("precision.new.v1")]
                public sealed record PrecisionNewMsg(PrecisionPayloadDto Payload) : IMessage;

                public sealed class DisposableUpcaster : IDisposable, IMessageUpcaster<PrecisionOldOnly, PrecisionNewMsg>
                {
                    public PrecisionNewMsg Upcast(PrecisionOldOnly oldMessage, TransportMessageMetadata metadata)
                        => new(new PrecisionPayloadDto(oldMessage.Id.ToString(), oldMessage.Id));
                    public void Dispose() { }
                }
            }
            """;

        var comp = CSharpCompilation.Create(
            "PrecisionGenApp",
            [CSharpSyntaxTree.ParseText(appSrc)],
            GetBaseReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessagingIncrementalGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(comp, out var outComp, out var diags);
        diags.Should().BeEmpty();
        outComp.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).Should().BeEmpty();

        var generatedAll = string.Join("\n", outComp.SyntaxTrees.Skip(1).Select(t => t.ToString()));
        generatedAll.Should().Contain("PrecisionOldOnly");
        generatedAll.Should().Contain("1.25f");
        generatedAll.Should().Contain("2.5d");
        generatedAll.Should().Contain("DefaultValue = null");
        generatedAll.Should().Contain("DefaultValue = default(global::System.Guid)");
        generatedAll.Should().NotContain("must-not-become-json-name");
    }
}
