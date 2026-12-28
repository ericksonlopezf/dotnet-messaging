// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Generators.Models;

internal readonly struct PartitionKeyInfo : IEquatable<PartitionKeyInfo>
{
    public string MessageFullName { get; }
    public string PropertyName { get; }
    public string PropertyType { get; }
    public bool IsNonNullableValueType { get; }
    public bool IsGuid { get; }
    public bool IsNullableGuid { get; }
    public bool IsInvariantFormattableValueType { get; }

    public PartitionKeyInfo(
        string messageFullName,
        string propertyName,
        string propertyType,
        bool isNonNullableValueType = false,
        bool isGuid = false,
        bool isNullableGuid = false,
        bool isInvariantFormattableValueType = false)
    {
        MessageFullName = messageFullName;
        PropertyName = propertyName;
        PropertyType = propertyType;
        IsNonNullableValueType = isNonNullableValueType;
        IsGuid = isGuid;
        IsNullableGuid = isNullableGuid;
        IsInvariantFormattableValueType = isInvariantFormattableValueType;
    }

    public bool Equals(PartitionKeyInfo other)
    {
        return string.Equals(MessageFullName, other.MessageFullName, StringComparison.Ordinal) &&
               string.Equals(PropertyName, other.PropertyName, StringComparison.Ordinal) &&
               string.Equals(PropertyType, other.PropertyType, StringComparison.Ordinal) &&
               IsNonNullableValueType == other.IsNonNullableValueType &&
               IsGuid == other.IsGuid &&
               IsNullableGuid == other.IsNullableGuid &&
               IsInvariantFormattableValueType == other.IsInvariantFormattableValueType;
    }

    public override bool Equals(object? obj) => obj is PartitionKeyInfo other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            var hash = MessageFullName != null ? StringComparer.Ordinal.GetHashCode(MessageFullName) : 0;
            hash = (hash * 397) ^ (PropertyName != null ? StringComparer.Ordinal.GetHashCode(PropertyName) : 0);
            hash = (hash * 397) ^ (PropertyType != null ? StringComparer.Ordinal.GetHashCode(PropertyType) : 0);
            int flags = (IsNonNullableValueType ? 1 : 0)
                        | (IsGuid ? 2 : 0)
                        | (IsNullableGuid ? 4 : 0)
                        | (IsInvariantFormattableValueType ? 8 : 0);
            if (flags != 0)
            {
                hash = (hash * 397) ^ flags;
            }

            return hash;
        }
    }

    public static bool operator ==(PartitionKeyInfo left, PartitionKeyInfo right) => left.Equals(right);
    public static bool operator !=(PartitionKeyInfo left, PartitionKeyInfo right) => !left.Equals(right);
}
