// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;

namespace EricksonLopez.Messaging.Contracts;

/// <summary>
/// Defines canonical reserved framework message header names and provides defensive sanitization for custom user headers.
/// </summary>
public static class ReservedMessageHeaders
{
    private static readonly HashSet<string> ReservedNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "message-id",
        "message-type",
        "correlation-id",
        "causation-id",
        "tenant-id",
        "traceparent",
        "tracestate",
        "partition-key",
        "content-type",
        "schema-version",
        "message-timestamp",
        "_elm_headers"
    };

    /// <summary>
    /// Determines whether the specified header key is reserved by the messaging framework envelope contract.
    /// </summary>
    /// <param name="headerName">The header key to inspect.</param>
    /// <returns><see langword="true"/> if the header key is reserved (case-insensitive); otherwise, <see langword="false"/>.</returns>
    public static bool IsReserved(string? headerName)
    {
        return !string.IsNullOrWhiteSpace(headerName) && ReservedNames.Contains(headerName);
    }

    /// <summary>
    /// Creates a defensive read-only snapshot of custom headers with all reserved system header keys stripped.
    /// </summary>
    /// <param name="headers">The source custom headers dictionary, if provided.</param>
    /// <returns>An immutable read-only dictionary containing only non-reserved user headers, or <see langword="null"/> when empty or <see langword="null"/>.</returns>
    public static IReadOnlyDictionary<string, string>? SanitizeAndSnapshot(IReadOnlyDictionary<string, string>? headers)
    {
        if (headers is null || headers.Count == 0)
        {
            return null;
        }

        var copy = new Dictionary<string, string>(headers.Count, StringComparer.Ordinal);
        foreach (var pair in headers)
        {
            if (string.IsNullOrWhiteSpace(pair.Key) || IsReserved(pair.Key))
            {
                continue;
            }

            copy[pair.Key] = pair.Value;
        }

        return copy.Count == 0 ? null : new ReadOnlyDictionary<string, string>(copy);
    }
}
