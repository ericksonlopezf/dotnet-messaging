// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Generators.Models;

internal readonly struct JsonTypeGenerationModel : IEquatable<JsonTypeGenerationModel>
{
    public string TypeFullName { get; }
    public string SafeIdentifier { get; }
    public JsonTypeKindModel Kind { get; }
    public bool IsValueType { get; }
    public bool IsRootMessage { get; }
    public string ConverterExpression { get; }
    public string ElementTypeFullName { get; }
    public string KeyTypeFullName { get; }
    public bool HasParameterlessCtor { get; }
    public bool UseParameterizedCtor { get; }
    public EquatableArray<JsonParameterGenerationModel> ConstructorParameters { get; }
    public EquatableArray<JsonPropertyGenerationModel> Properties { get; }

    public JsonTypeGenerationModel(
        string typeFullName,
        string safeIdentifier,
        JsonTypeKindModel kind,
        bool isValueType,
        bool isRootMessage = false,
        string converterExpression = "",
        string elementTypeFullName = "",
        string keyTypeFullName = "",
        bool hasParameterlessCtor = false,
        bool useParameterizedCtor = false,
        EquatableArray<JsonParameterGenerationModel> constructorParameters = default,
        EquatableArray<JsonPropertyGenerationModel> properties = default)
    {
        TypeFullName = typeFullName;
        SafeIdentifier = safeIdentifier;
        Kind = kind;
        IsValueType = isValueType;
        IsRootMessage = isRootMessage;
        ConverterExpression = converterExpression;
        ElementTypeFullName = elementTypeFullName;
        KeyTypeFullName = keyTypeFullName;
        HasParameterlessCtor = hasParameterlessCtor;
        UseParameterizedCtor = useParameterizedCtor;
        ConstructorParameters = constructorParameters;
        Properties = properties;
    }

    public bool Equals(JsonTypeGenerationModel other)
    {
        return string.Equals(TypeFullName, other.TypeFullName, StringComparison.Ordinal) &&
               string.Equals(SafeIdentifier, other.SafeIdentifier, StringComparison.Ordinal) &&
               Kind == other.Kind &&
               IsValueType == other.IsValueType &&
               IsRootMessage == other.IsRootMessage &&
               string.Equals(ConverterExpression, other.ConverterExpression, StringComparison.Ordinal) &&
               string.Equals(ElementTypeFullName, other.ElementTypeFullName, StringComparison.Ordinal) &&
               string.Equals(KeyTypeFullName, other.KeyTypeFullName, StringComparison.Ordinal) &&
               HasParameterlessCtor == other.HasParameterlessCtor &&
               UseParameterizedCtor == other.UseParameterizedCtor &&
               ConstructorParameters.Equals(other.ConstructorParameters) &&
               Properties.Equals(other.Properties);
    }

    public override bool Equals(object? obj) => obj is JsonTypeGenerationModel other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            int hash = TypeFullName != null ? StringComparer.Ordinal.GetHashCode(TypeFullName) : 0;
            hash = (hash * 397) ^ (SafeIdentifier != null ? StringComparer.Ordinal.GetHashCode(SafeIdentifier) : 0);
            hash = (hash * 397) ^ (int)Kind;
            int flags = (IsValueType ? 1 : 0) | (IsRootMessage ? 2 : 0) | (HasParameterlessCtor ? 4 : 0) | (UseParameterizedCtor ? 8 : 0);
            hash = (hash * 397) ^ flags;
            hash = (hash * 397) ^ (ConverterExpression != null ? StringComparer.Ordinal.GetHashCode(ConverterExpression) : 0);
            hash = (hash * 397) ^ (ElementTypeFullName != null ? StringComparer.Ordinal.GetHashCode(ElementTypeFullName) : 0);
            hash = (hash * 397) ^ (KeyTypeFullName != null ? StringComparer.Ordinal.GetHashCode(KeyTypeFullName) : 0);
            hash = (hash * 397) ^ ConstructorParameters.GetHashCode();
            hash = (hash * 397) ^ Properties.GetHashCode();
            return hash;
        }
    }
}
