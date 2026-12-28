// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Generators.Models;

internal enum JsonTypeKindModel
{
    PrimitiveConverter = 0,
    Enum = 1,
    Nullable = 2,
    Array = 3,
    List = 4,
    IList = 5,
    ICollection = 6,
    IEnumerable = 7,
    ISet = 8,
    Dictionary = 9,
    IDictionary = 10,
    IReadOnlyDictionary = 11,
    Object = 12,
    Unsupported = 13
}
