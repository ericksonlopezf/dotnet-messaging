// Copyright © Erickson Lopez. MIT License.
using System;
using AwesomeAssertions;
using EricksonLopez.Messaging.Generators.Models;
using Xunit;

namespace EricksonLopez.Messaging.Generators.Tests;

[Trait("Category", "Roslyn")]
public class ModelsTests
{
    [Fact]
    public void HandlerDiscoveryInfo_PropertiesAndEquality_WorkAsExpected()
    {
        var info1 = new HandlerDiscoveryInfo(
            handlerFullName: "Sample.MyHandler",
            messageFullName: "Sample.MyMessage",
            messageTypeName: "my-msg",
            handlerName: "MyHandler");

        var info2 = new HandlerDiscoveryInfo(
            handlerFullName: "Sample.MyHandler",
            messageFullName: "Sample.MyMessage",
            messageTypeName: "my-msg",
            handlerName: "MyHandler");

        info1.HandlerFullName.Should().Be("Sample.MyHandler");
        info1.MessageFullName.Should().Be("Sample.MyMessage");
        info1.MessageTypeName.Should().Be("my-msg");
        info1.HandlerName.Should().Be("MyHandler");

        // Equals
        info1.Equals(info2).Should().BeTrue();
        (info1 == info2).Should().BeTrue();
        (info1 != info2).Should().BeFalse();
        info1.Equals((object)info2).Should().BeTrue();
        info1.Equals((object?)null).Should().BeFalse();
        info1.Equals("not-a-struct").Should().BeFalse();
        info1.GetHashCode().Should().Be(info2.GetHashCode());

        unchecked
        {
            var expected = StringComparer.Ordinal.GetHashCode("Sample.MyHandler");
            expected = (expected * 397) ^ StringComparer.Ordinal.GetHashCode("Sample.MyMessage");
            expected = (expected * 397) ^ StringComparer.Ordinal.GetHashCode("my-msg");
            expected = (expected * 397) ^ StringComparer.Ordinal.GetHashCode("MyHandler");
            info1.GetHashCode().Should().Be(expected);
        }

        // Field differences
        var diffHandlerFull = new HandlerDiscoveryInfo("Other.MyHandler", "Sample.MyMessage", "my-msg", "MyHandler");
        info1.Equals(diffHandlerFull).Should().BeFalse();
        (info1 == diffHandlerFull).Should().BeFalse();
        (info1 != diffHandlerFull).Should().BeTrue();
        info1.GetHashCode().Should().NotBe(diffHandlerFull.GetHashCode());

        var diffMsgFull = new HandlerDiscoveryInfo("Sample.MyHandler", "Other.MyMessage", "my-msg", "MyHandler");
        info1.Equals(diffMsgFull).Should().BeFalse();
        info1.GetHashCode().Should().NotBe(diffMsgFull.GetHashCode());

        var diffMsgType = new HandlerDiscoveryInfo("Sample.MyHandler", "Sample.MyMessage", "other-msg", "MyHandler");
        info1.Equals(diffMsgType).Should().BeFalse();
        info1.GetHashCode().Should().NotBe(diffMsgType.GetHashCode());

        var diffHandlerName = new HandlerDiscoveryInfo("Sample.MyHandler", "Sample.MyMessage", "my-msg", "OtherHandler");
        info1.Equals(diffHandlerName).Should().BeFalse();
        info1.GetHashCode().Should().NotBe(diffHandlerName.GetHashCode());

        // Null fields in constructor
        var nullFields = new HandlerDiscoveryInfo(null!, null!, null!, null!);
        nullFields.GetHashCode().Should().Be(0);
        nullFields.Equals(info1).Should().BeFalse();
    }

    [Fact]
    public void PartitionKeyInfo_PropertiesAndEquality_WorkAsExpected()
    {
        var info1 = new PartitionKeyInfo(
            messageFullName: "Sample.OrderMessage",
            propertyName: "OrderId",
            propertyType: "System.Guid");

        var info2 = new PartitionKeyInfo(
            messageFullName: "Sample.OrderMessage",
            propertyName: "OrderId",
            propertyType: "System.Guid");

        info1.MessageFullName.Should().Be("Sample.OrderMessage");
        info1.PropertyName.Should().Be("OrderId");
        info1.PropertyType.Should().Be("System.Guid");

        // Equals
        info1.Equals(info2).Should().BeTrue();
        (info1 == info2).Should().BeTrue();
        (info1 != info2).Should().BeFalse();
        info1.Equals((object)info2).Should().BeTrue();
        info1.Equals((object?)null).Should().BeFalse();
        info1.Equals(12345).Should().BeFalse();
        info1.GetHashCode().Should().Be(info2.GetHashCode());

        unchecked
        {
            var expected = StringComparer.Ordinal.GetHashCode("Sample.OrderMessage");
            expected = (expected * 397) ^ StringComparer.Ordinal.GetHashCode("OrderId");
            expected = (expected * 397) ^ StringComparer.Ordinal.GetHashCode("System.Guid");
            info1.GetHashCode().Should().Be(expected);
        }

        // Field differences
        var diffMsg = new PartitionKeyInfo("Other.OrderMessage", "OrderId", "System.Guid");
        info1.Equals(diffMsg).Should().BeFalse();
        (info1 == diffMsg).Should().BeFalse();
        (info1 != diffMsg).Should().BeTrue();
        info1.GetHashCode().Should().NotBe(diffMsg.GetHashCode());

        var diffProp = new PartitionKeyInfo("Sample.OrderMessage", "CustomerId", "System.Guid");
        info1.Equals(diffProp).Should().BeFalse();
        info1.GetHashCode().Should().NotBe(diffProp.GetHashCode());

        var diffType = new PartitionKeyInfo("Sample.OrderMessage", "OrderId", "System.Int64");
        info1.Equals(diffType).Should().BeFalse();
        info1.GetHashCode().Should().NotBe(diffType.GetHashCode());

        // Null fields
        var nullFields = new PartitionKeyInfo(null!, null!, null!);
        nullFields.GetHashCode().Should().Be(0);
        nullFields.Equals(info1).Should().BeFalse();

        // Boolean flags equality & bitmask hash differences
        var baseFlags = new PartitionKeyInfo("M", "P", "T", true, true, true, true);
        var sameFlags = new PartitionKeyInfo("M", "P", "T", true, true, true, true);
        baseFlags.Equals(sameFlags).Should().BeTrue();
        baseFlags.GetHashCode().Should().Be(sameFlags.GetHashCode());

        var f1 = new PartitionKeyInfo("M", "P", "T", false, true, true, true);
        var f2 = new PartitionKeyInfo("M", "P", "T", true, false, true, true);
        var f3 = new PartitionKeyInfo("M", "P", "T", true, true, false, true);
        var f4 = new PartitionKeyInfo("M", "P", "T", true, true, true, false);
        foreach (var variant in new[] { f1, f2, f3, f4 })
        {
            baseFlags.Equals(variant).Should().BeFalse();
            baseFlags.GetHashCode().Should().NotBe(variant.GetHashCode());
        }
    }

    [Fact]
    public void EquatableArrayAndJsonGenerationModels_PropertiesEqualityAndHashCodes_KillAllModelMutants()
    {
        // 1) EquatableArray<string> (default, Empty, elements, ==, !=, indexer, enumerators, GetHashCode)
        EquatableArray<string> defaultArr = default;
        defaultArr.Length.Should().Be(0);
        defaultArr.AsImmutableArray().IsEmpty.Should().BeTrue();
        (defaultArr == EquatableArray<string>.Empty).Should().BeTrue();
        (defaultArr != EquatableArray<string>.Empty).Should().BeFalse();
        defaultArr.GetHashCode().Should().Be(17);
        var fromDefaultImmut = new EquatableArray<string>(default);
        fromDefaultImmut.Length.Should().Be(0);
        fromDefaultImmut.AsImmutableArray().IsDefault.Should().BeFalse();

        var arrA = new EquatableArray<string>(System.Collections.Immutable.ImmutableArray.Create("a", "b"));
        var arrA2 = new EquatableArray<string>(System.Collections.Immutable.ImmutableArray.Create("a", "b"));
        var arrB = new EquatableArray<string>(System.Collections.Immutable.ImmutableArray.Create("a", "c"));
        var arrLen = new EquatableArray<string>(System.Collections.Immutable.ImmutableArray.Create("a"));

        arrA.Length.Should().Be(2);
        arrA[0].Should().Be("a");
        arrA[1].Should().Be("b");
        (arrA == arrA2).Should().BeTrue();
        (arrA != arrB).Should().BeTrue();
        arrA.Equals((object)arrA2).Should().BeTrue();
        arrA.Equals((object?)null).Should().BeFalse();
        arrA.Equals((object)"wrong").Should().BeFalse();
        EquatableArray<string>.Empty.Equals((object)"wrong").Should().BeFalse();
        arrA.Equals(arrLen).Should().BeFalse();
        arrA.GetHashCode().Should().Be(unchecked(((17 * 31) + "a".GetHashCode()) * 31 + "b".GetHashCode()));
        arrA.GetHashCode().Should().NotBe(arrB.GetHashCode());

        var iteratedTyped = new System.Collections.Generic.List<string>();
        foreach (var item in (System.Collections.Generic.IEnumerable<string>)arrA) iteratedTyped.Add(item);
        iteratedTyped.Should().Equal("a", "b");

        var iteratedUntyped = new System.Collections.Generic.List<object?>();
        foreach (var item in (System.Collections.IEnumerable)arrA) iteratedUntyped.Add(item);
        iteratedUntyped.Should().Equal("a", "b");

        // 2) JsonParameterGenerationModel (exact deterministic GetHashCode formula verification)
        var pBase = new JsonParameterGenerationModel("id", "System.Guid", 2, true, true, true, "default");
        var pSame = new JsonParameterGenerationModel("id", "System.Guid", 2, true, true, true, "default");
        pBase.Equals(pSame).Should().BeTrue();
        pBase.Equals((object)pSame).Should().BeTrue();
        pBase.Equals((object?)null).Should().BeFalse();
        int expectedPBaseHash = unchecked(
            ((((StringComparer.Ordinal.GetHashCode("id") * 397)
               ^ StringComparer.Ordinal.GetHashCode("System.Guid")) * 397 ^ 2) * 397 ^ 7) * 397
            ^ StringComparer.Ordinal.GetHashCode("default"));
        pBase.GetHashCode().Should().Be(expectedPBaseHash);

        var pNulls = new JsonParameterGenerationModel(null!, null!, 0, false, false, false, null!);
        pNulls.GetHashCode().Should().Be(0);

        foreach (var pDiff in new[]
        {
            new JsonParameterGenerationModel("other", "System.Guid", 2, true, true, true, "default"),
            new JsonParameterGenerationModel("id", "System.Int32", 2, true, true, true, "default"),
            new JsonParameterGenerationModel("id", "System.Guid", 3, true, true, true, "default"),
            new JsonParameterGenerationModel("id", "System.Guid", 2, false, true, true, "default"),
            new JsonParameterGenerationModel("id", "System.Guid", 2, true, false, true, "default"),
            new JsonParameterGenerationModel("id", "System.Guid", 2, true, true, false, "default"),
            new JsonParameterGenerationModel("id", "System.Guid", 2, true, true, true, "null")
        })
        {
            pBase.Equals(pDiff).Should().BeFalse();
            pBase.GetHashCode().Should().NotBe(pDiff.GetHashCode());
        }

        // 3) JsonPropertyGenerationModel (exact deterministic GetHashCode formula verification)
        var propBase = new JsonPropertyGenerationModel("Amount", "amt", "System.Decimal", true, true, true, true);
        var propSame = new JsonPropertyGenerationModel("Amount", "amt", "System.Decimal", true, true, true, true);
        propBase.Equals(propSame).Should().BeTrue();
        propBase.Equals((object)propSame).Should().BeTrue();
        propBase.Equals((object?)null).Should().BeFalse();
        int expectedPropHash = unchecked(
            (((StringComparer.Ordinal.GetHashCode("Amount") * 397)
              ^ StringComparer.Ordinal.GetHashCode("amt")) * 397
             ^ StringComparer.Ordinal.GetHashCode("System.Decimal")) * 397 ^ 15);
        propBase.GetHashCode().Should().Be(expectedPropHash);

        var propNulls = new JsonPropertyGenerationModel(null!, null, null!, false, false, false, false);
        propNulls.GetHashCode().Should().Be(0);

        foreach (var propDiff in new[]
        {
            new JsonPropertyGenerationModel("Other", "amt", "System.Decimal", true, true, true, true),
            new JsonPropertyGenerationModel("Amount", "other_amt", "System.Decimal", true, true, true, true),
            new JsonPropertyGenerationModel("Amount", "amt", "System.Double", true, true, true, true),
            new JsonPropertyGenerationModel("Amount", "amt", "System.Decimal", false, true, true, true),
            new JsonPropertyGenerationModel("Amount", "amt", "System.Decimal", true, false, true, true),
            new JsonPropertyGenerationModel("Amount", "amt", "System.Decimal", true, true, false, true),
            new JsonPropertyGenerationModel("Amount", "amt", "System.Decimal", true, true, true, false)
        })
        {
            propBase.Equals(propDiff).Should().BeFalse();
            propBase.GetHashCode().Should().NotBe(propDiff.GetHashCode());
        }

        // 4) JsonTypeGenerationModel (exact deterministic GetHashCode formula verification)
        var paramsArr1 = new EquatableArray<JsonParameterGenerationModel>(System.Collections.Immutable.ImmutableArray.Create(pBase));
        var paramsArr2 = EquatableArray<JsonParameterGenerationModel>.Empty;
        var propsArr1 = new EquatableArray<JsonPropertyGenerationModel>(System.Collections.Immutable.ImmutableArray.Create(propBase));
        var propsArr2 = EquatableArray<JsonPropertyGenerationModel>.Empty;

        var tBase = new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, true, true, "Conv", "Elem", "Key", true, true, paramsArr1, propsArr1);
        var tSame = new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, true, true, "Conv", "Elem", "Key", true, true, paramsArr1, propsArr1);
        tBase.Equals(tSame).Should().BeTrue();
        tBase.Equals((object)tSame).Should().BeTrue();
        tBase.Equals((object?)null).Should().BeFalse();
        int expectedTypeHash;
        unchecked
        {
            expectedTypeHash = StringComparer.Ordinal.GetHashCode("Ns.T");
            expectedTypeHash = (expectedTypeHash * 397) ^ StringComparer.Ordinal.GetHashCode("Ns_T");
            expectedTypeHash = (expectedTypeHash * 397) ^ (int)JsonTypeKindModel.Object;
            expectedTypeHash = (expectedTypeHash * 397) ^ 15;
            expectedTypeHash = (expectedTypeHash * 397) ^ StringComparer.Ordinal.GetHashCode("Conv");
            expectedTypeHash = (expectedTypeHash * 397) ^ StringComparer.Ordinal.GetHashCode("Elem");
            expectedTypeHash = (expectedTypeHash * 397) ^ StringComparer.Ordinal.GetHashCode("Key");
            expectedTypeHash = (expectedTypeHash * 397) ^ paramsArr1.GetHashCode();
            expectedTypeHash = (expectedTypeHash * 397) ^ propsArr1.GetHashCode();
        }
        tBase.GetHashCode().Should().Be(expectedTypeHash);

        var tNulls = new JsonTypeGenerationModel(null!, null!, JsonTypeKindModel.Unsupported, false, false, null!, null!, null!);
        int expectedNullTypeHash;
        unchecked
        {
            expectedNullTypeHash = ((((((0 * 397) ^ (int)JsonTypeKindModel.Unsupported) * 397) * 397) * 397) * 397) * 397 ^ 17;
            expectedNullTypeHash = (expectedNullTypeHash * 397) ^ 17;
        }
        tNulls.GetHashCode().Should().Be(expectedNullTypeHash);

        foreach (var tDiff in new[]
        {
            new JsonTypeGenerationModel("Ns.Other", "Ns_T", JsonTypeKindModel.Object, true, true, "Conv", "Elem", "Key", true, true, paramsArr1, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_Other", JsonTypeKindModel.Object, true, true, "Conv", "Elem", "Key", true, true, paramsArr1, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.List, true, true, "Conv", "Elem", "Key", true, true, paramsArr1, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, false, true, "Conv", "Elem", "Key", true, true, paramsArr1, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, true, false, "Conv", "Elem", "Key", true, true, paramsArr1, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, true, true, "OtherConv", "Elem", "Key", true, true, paramsArr1, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, true, true, "Conv", "OtherElem", "Key", true, true, paramsArr1, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, true, true, "Conv", "Elem", "OtherKey", true, true, paramsArr1, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, true, true, "Conv", "Elem", "Key", false, true, paramsArr1, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, true, true, "Conv", "Elem", "Key", true, false, paramsArr1, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, true, true, "Conv", "Elem", "Key", true, true, paramsArr2, propsArr1),
            new JsonTypeGenerationModel("Ns.T", "Ns_T", JsonTypeKindModel.Object, true, true, "Conv", "Elem", "Key", true, true, paramsArr1, propsArr2)
        })
        {
            tBase.Equals(tDiff).Should().BeFalse();
            tBase.GetHashCode().Should().NotBe(tDiff.GetHashCode());
        }

        // 5) PartitionKeyInfo exact GetHashCode formula with flags != 0
        var pkWithFlags = new PartitionKeyInfo("M", "P", "T", isNonNullableValueType: true, isGuid: true, isNullableGuid: false, isInvariantFormattableValueType: true);
        int expectedPkHash = unchecked(
            (((StringComparer.Ordinal.GetHashCode("M") * 397)
              ^ StringComparer.Ordinal.GetHashCode("P")) * 397
             ^ StringComparer.Ordinal.GetHashCode("T")) * 397 ^ 11);
        pkWithFlags.GetHashCode().Should().Be(expectedPkHash);

        // 6) MessagingIncrementalGenerator.ShouldSkipReferencedAssembly exact prefix coverage
        MessagingIncrementalGenerator.ShouldSkipReferencedAssembly(null).Should().BeTrue();
        MessagingIncrementalGenerator.ShouldSkipReferencedAssembly(string.Empty).Should().BeTrue();
        foreach (var ignored in new[]
        {
            "System.Runtime",
            "Microsoft.Extensions.Logging",
            "mscorlib",
            "netstandard",
            "EricksonLopez.Messaging.Abstractions",
            "EricksonLopez.Result",
            "EricksonLopez.Idempotency.Abstractions",
            "EricksonLopez.Events.Contracts",
            "xunit.core",
            "NSubstitute",
            "AwesomeAssertions",
            "Confluent.Kafka",
            "RabbitMQ.Client",
            "AWSSDK.SQS",
            "Azure.Messaging.ServiceBus",
            "OpenTelemetry.Api"
        })
        {
            MessagingIncrementalGenerator.ShouldSkipReferencedAssembly(ignored).Should().BeTrue(ignored);
        }

        MessagingIncrementalGenerator.ShouldSkipReferencedAssembly("MyCompany.Orders.Contracts").Should().BeFalse();
    }
}
