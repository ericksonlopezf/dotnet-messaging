// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Generators.Models;

internal readonly struct JsonPropertyGenerationModel : IEquatable<JsonPropertyGenerationModel>
{
    public string PropertyName { get; }
    public string? ExplicitJsonName { get; }
    public string TypeFullName { get; }
    public bool HasPublicNonInitSetter { get; }
    public bool IsVirtual { get; }
    public bool IsGetNullable { get; }
    public bool IsSetNullable { get; }

    public JsonPropertyGenerationModel(
        string propertyName,
        string? explicitJsonName,
        string typeFullName,
        bool hasPublicNonInitSetter,
        bool isVirtual,
        bool isGetNullable,
        bool isSetNullable)
    {
        PropertyName = propertyName;
        ExplicitJsonName = explicitJsonName;
        TypeFullName = typeFullName;
        HasPublicNonInitSetter = hasPublicNonInitSetter;
        IsVirtual = isVirtual;
        IsGetNullable = isGetNullable;
        IsSetNullable = isSetNullable;
    }

    public bool Equals(JsonPropertyGenerationModel other)
    {
        return string.Equals(PropertyName, other.PropertyName, StringComparison.Ordinal) &&
               string.Equals(ExplicitJsonName, other.ExplicitJsonName, StringComparison.Ordinal) &&
               string.Equals(TypeFullName, other.TypeFullName, StringComparison.Ordinal) &&
               HasPublicNonInitSetter == other.HasPublicNonInitSetter &&
               IsVirtual == other.IsVirtual &&
               IsGetNullable == other.IsGetNullable &&
               IsSetNullable == other.IsSetNullable;
    }

    public override bool Equals(object? obj) => obj is JsonPropertyGenerationModel other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            int hash = PropertyName != null ? StringComparer.Ordinal.GetHashCode(PropertyName) : 0;
            hash = (hash * 397) ^ (ExplicitJsonName != null ? StringComparer.Ordinal.GetHashCode(ExplicitJsonName) : 0);
            hash = (hash * 397) ^ (TypeFullName != null ? StringComparer.Ordinal.GetHashCode(TypeFullName) : 0);
            int flags = (HasPublicNonInitSetter ? 1 : 0) | (IsVirtual ? 2 : 0) | (IsGetNullable ? 4 : 0) | (IsSetNullable ? 8 : 0);
            hash = (hash * 397) ^ flags;
            return hash;
        }
    }
}
