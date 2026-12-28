// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Generators.Models;

internal readonly struct JsonParameterGenerationModel : IEquatable<JsonParameterGenerationModel>
{
    public string Name { get; }
    public string TypeFullName { get; }
    public int Position { get; }
    public bool IsNullable { get; }
    public bool IsValueType { get; }
    public bool HasDefaultValue { get; }
    public string DefaultValueLiteral { get; }

    public JsonParameterGenerationModel(
        string name,
        string typeFullName,
        int position,
        bool isNullable,
        bool isValueType,
        bool hasDefaultValue,
        string defaultValueLiteral)
    {
        Name = name;
        TypeFullName = typeFullName;
        Position = position;
        IsNullable = isNullable;
        IsValueType = isValueType;
        HasDefaultValue = hasDefaultValue;
        DefaultValueLiteral = defaultValueLiteral;
    }

    public bool Equals(JsonParameterGenerationModel other)
    {
        return string.Equals(Name, other.Name, StringComparison.Ordinal) &&
               string.Equals(TypeFullName, other.TypeFullName, StringComparison.Ordinal) &&
               Position == other.Position &&
               IsNullable == other.IsNullable &&
               IsValueType == other.IsValueType &&
               HasDefaultValue == other.HasDefaultValue &&
               string.Equals(DefaultValueLiteral, other.DefaultValueLiteral, StringComparison.Ordinal);
    }

    public override bool Equals(object? obj) => obj is JsonParameterGenerationModel other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            int hash = Name != null ? StringComparer.Ordinal.GetHashCode(Name) : 0;
            hash = (hash * 397) ^ (TypeFullName != null ? StringComparer.Ordinal.GetHashCode(TypeFullName) : 0);
            hash = (hash * 397) ^ Position;
            int flags = (IsNullable ? 1 : 0) | (IsValueType ? 2 : 0) | (HasDefaultValue ? 4 : 0);
            hash = (hash * 397) ^ flags;
            hash = (hash * 397) ^ (DefaultValueLiteral != null ? StringComparer.Ordinal.GetHashCode(DefaultValueLiteral) : 0);
            return hash;
        }
    }
}
