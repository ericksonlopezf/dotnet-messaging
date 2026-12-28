// Copyright © Erickson Lopez. MIT License.
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace EricksonLopez.Messaging.Transport;

/// <summary>
/// Defines an optional readiness probe contract for physical message transports.
/// </summary>
public interface ITransportReadinessCheck
{
    /// <summary>
    /// Verifies that the underlying broker connection, socket, or channel is healthy and ready to process traffic.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the check operation.</param>
    /// <returns>A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) check operation. The result is a <see cref="HealthCheckResult"/> indicating transport readiness status.</returns>
    ValueTask<HealthCheckResult> CheckReadinessAsync(CancellationToken cancellationToken = default);
}
