using System;

namespace OutboxFlow.Hosting
{
    /// <summary>
    /// Host-level behavior of the OutboxFlow background service.
    /// </summary>
    public sealed class OutboxFlowHostingOptions
    {
        /// <summary>
        /// When <see langword="true"/>, the background service calls <c>EnsureSchemaAsync</c> on the outbox store (and on
        /// the inbox store, when registered) before starting the relay. Default: <see langword="false"/>.
        /// </summary>
        public bool EnsureSchemaOnStartup { get; set; }

        /// <summary>
        /// When <see langword="true"/>, the background service periodically prunes succeeded messages (when the outbox store
        /// implements <see cref="Abstractions.IOutboxMaintenanceStore"/>) and, when <see cref="InboxRetention"/> is set, old
        /// inbox records. Default: <see langword="false"/>.
        /// </summary>
        public bool AutoPruneEnabled { get; set; }

        /// <summary>Interval between automatic prune runs; the first run starts right after the relay. Default: 1 hour.</summary>
        public TimeSpan AutoPruneInterval { get; set; } = TimeSpan.FromHours(1);

        /// <summary>Minimum age of a succeeded message (by processing time) before it is pruned. Default: 7 days.</summary>
        public TimeSpan SucceededRetention { get; set; } = TimeSpan.FromDays(7);

        /// <summary>
        /// Minimum age of an inbox record before it is pruned, or <see langword="null"/> to keep inbox records.
        /// Choose a value longer than the longest possible redelivery window. Default: <see langword="null"/>.
        /// </summary>
        public TimeSpan? InboxRetention { get; set; }

        /// <summary>Maximum number of messages deleted per chunk. Default: 1000.</summary>
        public int PruneBatchSize { get; set; } = 1000;

        /// <summary>Validates the automatic prune settings.</summary>
        /// <exception cref="ArgumentException">A value is outside its permitted range.</exception>
        public void Validate()
        {
            if (AutoPruneInterval <= TimeSpan.Zero || AutoPruneInterval.TotalMilliseconds > int.MaxValue)
            {
                throw new ArgumentOutOfRangeException(nameof(AutoPruneInterval), "AutoPruneInterval must be greater than zero and fit a timer delay.");
            }

            if (SucceededRetention < TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(SucceededRetention), "SucceededRetention must not be negative.");
            }

            if (InboxRetention.HasValue && InboxRetention.Value < TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(InboxRetention), "InboxRetention must not be negative.");
            }

            if (PruneBatchSize <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(PruneBatchSize), "PruneBatchSize must be greater than zero.");
            }
        }
    }

    /// <summary>
    /// Thresholds used by <see cref="OutboxHealthCheck"/>.
    /// </summary>
    public sealed class OutboxHealthCheckOptions
    {
        /// <summary>Consecutive poll failures at which the relay is reported as degraded. Default: 1.</summary>
        public int DegradedPollFailureThreshold { get; set; } = 1;

        /// <summary>Consecutive poll failures at which the relay is reported as unhealthy. Default: 5.</summary>
        public int UnhealthyPollFailureThreshold { get; set; } = 5;

        /// <summary>
        /// Maximum time the oldest eligible message may wait for a worker before the relay is reported as degraded, or
        /// <see langword="null"/> to disable the check. Requires a store implementing
        /// <see cref="Abstractions.IOutboxMetricsStore"/>. Default: <see langword="null"/>.
        /// </summary>
        public TimeSpan? MaxPendingLag { get; set; }

        /// <summary>
        /// Maximum number of dead-lettered messages before the relay is reported as degraded, or <see langword="null"/> to
        /// disable the check. Requires a store implementing <see cref="Abstractions.IOutboxMetricsStore"/>.
        /// Default: <see langword="null"/>.
        /// </summary>
        public long? MaxDeadLetterCount { get; set; }
    }
}
