// Copyright © Erickson Lopez. MIT License.
using System.Text.RegularExpressions;

namespace EricksonLopez.Messaging.Diagnostics;

/// <summary>
/// Redacts credentials, shared access keys, passwords, and embedded URI secrets from diagnostic descriptions before logging or telemetry emission.
/// </summary>
public static partial class SecretRedactor
{
    [GeneratedRegex(@"(?<=://[^/\s:@""';?]+:)[^@\s""';/?]+(?=@)", RegexOptions.CultureInvariant)]
    private static partial Regex UriCredentialRegex();

    [GeneratedRegex(@"(?<=(?:SharedAccessKey|AccountKey|SecretAccessKey|Password|Pwd|ApiKey|Token|sasl\.password)=)[^;&\s""'\r\n]+", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex KeyValueSecretRegex();

    /// <summary>
    /// Redacts known credential patterns from the supplied diagnostic message.
    /// </summary>
    /// <param name="message">The diagnostic string to sanitize.</param>
    /// <returns>A sanitized string with secret values replaced by <c>[REDACTED]</c>.</returns>
    public static string Sanitize(string? message)
    {
        if (string.IsNullOrEmpty(message))
        {
            return string.Empty;
        }

        var redacted = UriCredentialRegex().Replace(message, "[REDACTED]");
        return KeyValueSecretRegex().Replace(redacted, "[REDACTED]");
    }
}
