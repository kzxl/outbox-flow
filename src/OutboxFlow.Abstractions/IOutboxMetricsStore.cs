using System;
using System.Threading;
using System.Threading.Tasks;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Optional capability of an <see cref="IOutboxStore"/> that reports aggregate queue metrics.
    /// </summary>
    /// <remarks>Implementations should answer from indexes only so that the call is cheap enough for health probes.</remarks>
    public interface IOutboxMetricsStore
    {
        /// <summary>Reads the current queue metrics.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A new metrics snapshot.</returns>
        Task<OutboxQueueMetrics> GetQueueMetricsAsync(CancellationToken cancellationToken = default);
    }

    /// <summary>
    /// Point-in-time aggregate metrics of an outbox queue.
    /// </summary>
    public sealed class OutboxQueueMetrics
    {
        /// <summary>Number of messages in <see cref="OutboxMessageStatus.Pending"/>.</summary>
        public long PendingCount { get; set; }

        /// <summary>Number of messages in <see cref="OutboxMessageStatus.RetryScheduled"/>.</summary>
        public long RetryScheduledCount { get; set; }

        /// <summary>Number of messages in <see cref="OutboxMessageStatus.DeadLettered"/>.</summary>
        public long DeadLetterCount { get; set; }

        /// <summary>
        /// Earliest <see cref="OutboxMessage.NextAttemptUtc"/> among pending and retry-scheduled messages, or
        /// <see langword="null"/> when there are none. "now − OldestPendingUtc" is the time the oldest eligible message has
        /// been waiting for a worker (negative values mean nothing is due yet).
        /// </summary>
        public DateTime? OldestPendingUtc { get; set; }
    }
}
