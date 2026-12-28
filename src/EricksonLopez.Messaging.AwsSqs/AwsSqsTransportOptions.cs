// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Transport.AwsSqs;

/// <summary>
/// Specifies configuration options for the AWS SQS message transport.
/// </summary>
public sealed class AwsSqsTransportOptions
{
    /// <summary>
    /// Gets or sets the AWS region system name.
    /// </summary>
    /// <value>An AWS region system name (for example, <c>"us-east-1"</c>). The default value is <c>"us-east-1"</c>.</value>
    public string Region { get; set; } = "us-east-1";

    /// <summary>
    /// Gets or sets the optional explicit service endpoint URL for local emulation or custom endpoints.
    /// </summary>
    /// <value>A custom service URL overriding <see cref="Region"/>, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? ServiceUrl { get; set; }

    /// <summary>
    /// Gets or sets the message poll wait time in seconds for long polling.
    /// </summary>
    /// <value>A duration in seconds. The default value is <c>20</c> seconds.</value>
    public int WaitTimeSeconds { get; set; } = 20;

    /// <summary>
    /// Gets or sets the maximum number of messages to retrieve in a single poll batch.
    /// </summary>
    /// <value>A message count clamped between <c>1</c> and <c>10</c>. The default value is <c>10</c> messages.</value>
    public int MaxNumberOfMessages { get; set; } = 10;

    /// <summary>
    /// Gets or sets a value indicating whether UTF-8 JSON payloads are transmitted directly as raw UTF-8 strings
    /// instead of Base64-encoded strings, avoiding the +33.3% Base64 size inflation toward AWS SQS's 256 KB message size limit.
    /// </summary>
    /// <value><see langword="true"/> to send raw UTF-8 strings; <see langword="false"/> to Base64-encode payloads. The default value is <see langword="false"/>.</value>
    public bool UseRawJsonPayload { get; set; }
}
