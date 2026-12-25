using System;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Point-in-time view of relay health and throughput counters.
    /// </summary>
    public sealed class OutboxHealthSnapshot
    {
        /// <summary>Lease owner identifier of the relay.</summary>
        public string WorkerId { get; internal set; } = string.Empty;

        /// <summary>Whether the background loops are running.</summary>
        public bool IsRunning { get; internal set; }

        /// <summary>UTC time the relay was last started, if ever.</summary>
        public DateTime? StartedUtc { get; internal set; }

        /// <summary>UTC time of the most recent poll, if any.</summary>
        public DateTime? LastPollUtc { get; internal set; }

        /// <summary>Number of messages claimed by the most recent poll.</summary>
        public int LastClaimCount { get; internal set; }

        /// <summary>Current adaptive poll interval.</summary>
        public TimeSpan CurrentPollInterval { get; internal set; }

        /// <summary>Messages buffered in the channel and not yet picked up by a worker.</summary>
        public int ChannelDepth { get; internal set; }

        /// <summary>Messages currently being processed.</summary>
        public int InFlight { get; internal set; }

        /// <summary>Total messages claimed since construction.</summary>
        public long TotalClaimed { get; internal set; }

        /// <summary>Total messages acknowledged.</summary>
        public long TotalSucceeded { get; internal set; }

        /// <summary>Total attempts rescheduled for retry.</summary>
        public long TotalRetried { get; internal set; }

        /// <summary>Total messages moved to the dead-letter queue.</summary>
        public long TotalDeadLettered { get; internal set; }

        /// <summary>Total attempts abandoned because the lease was lost.</summary>
        public long TotalLeasesLost { get; internal set; }

        /// <summary>Total unexpected errors raised by the store or the relay itself.</summary>
        public long TotalErrors { get; internal set; }

        /// <summary>Number of consecutive failed polls; zero when the store is reachable.</summary>
        public int ConsecutivePollFailures { get; internal set; }

        /// <summary>Description of the most recent unexpected error.</summary>
        public string? LastError { get; internal set; }

        /// <summary>UTC time of the most recent unexpected error.</summary>
        public DateTime? LastErrorUtc { get; internal set; }

        /// <summary>
        /// Gets a value indicating whether the relay is running and able to poll the store.
        /// </summary>
        public bool IsHealthy => IsRunning && ConsecutivePollFailures == 0;
    }
}
