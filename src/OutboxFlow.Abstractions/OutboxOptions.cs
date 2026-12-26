using System;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Configuration of the outbox relay.
    /// </summary>
    public sealed class OutboxOptions
    {
        /// <summary>Unique identifier of this relay instance, used as the lease owner. Default: machine name plus a random suffix.</summary>
        public string WorkerId { get; set; } = Environment.MachineName + "-" + Guid.NewGuid().ToString("N").Substring(0, 12);

        /// <summary>Maximum number of messages claimed per poll. Default: 100.</summary>
        public int BatchSize { get; set; } = 100;

        /// <summary>Capacity of the bounded in-process buffer between the poller and the workers. Default: 200.</summary>
        public int ChannelCapacity { get; set; } = 200;

        /// <summary>Number of concurrent message processors. Default: <see cref="Environment.ProcessorCount"/>.</summary>
        public int MaxDegreeOfParallelism { get; set; } = Environment.ProcessorCount;

        /// <summary>Lease granted on claim and on each renewal. Default: 30 seconds.</summary>
        public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromSeconds(30);

        /// <summary>Interval between lease renewals while a handler is running. Must be shorter than <see cref="LeaseDuration"/>. Default: 10 seconds.</summary>
        public TimeSpan LeaseRenewalInterval { get; set; } = TimeSpan.FromSeconds(10);

        /// <summary>Poll interval used while messages are flowing. Default: 100 milliseconds.</summary>
        public TimeSpan PollIntervalMin { get; set; } = TimeSpan.FromMilliseconds(100);

        /// <summary>Upper bound of the adaptive poll interval while the outbox is idle. Default: 5 seconds.</summary>
        public TimeSpan PollIntervalMax { get; set; } = TimeSpan.FromSeconds(5);

        /// <summary>Attempt limit stamped on messages enqueued without an explicit <see cref="OutboxMessage.MaxAttempts"/>. Default: 10.</summary>
        public int DefaultMaxAttempts { get; set; } = 10;

        /// <summary>Maximum time <c>StopAsync</c> waits for in-flight messages before cancelling handlers. Default: 30 seconds.</summary>
        public TimeSpan ShutdownDrainTimeout { get; set; } = TimeSpan.FromSeconds(30);

        /// <summary>Retry delay policy.</summary>
        public RetryBackoffOptions RetryBackoff { get; set; } = new RetryBackoffOptions();

        /// <summary>When <see langword="true"/>, messages with an idempotency key are deduplicated through the inbox store. Default: <see langword="false"/>.</summary>
        public bool EnableInboxDeduplication { get; set; }

        /// <summary>
        /// When <see langword="true"/>, messages whose topic has no registered handler are dead-lettered;
        /// otherwise they are retried with backoff. Default: <see langword="true"/>.
        /// </summary>
        public bool DeadLetterOnMissingHandler { get; set; } = true;

        /// <summary>
        /// When <see langword="true"/> and the store implements <see cref="IBatchLeaseStore"/>, the relay renews the leases of
        /// all in-flight messages with one coalesced call per <see cref="LeaseRenewalInterval"/> instead of one renewal loop
        /// per message. Default: <see langword="true"/>.
        /// </summary>
        public bool UseBatchLeaseRenewal { get; set; } = true;

        /// <summary>Validates the option values.</summary>
        /// <exception cref="ArgumentException">A value is missing or outside its permitted range.</exception>
        public void Validate()
        {
            if (string.IsNullOrWhiteSpace(WorkerId))
            {
                throw new ArgumentException("WorkerId must be provided.", nameof(WorkerId));
            }

            RequirePositive(BatchSize, nameof(BatchSize));
            RequirePositive(ChannelCapacity, nameof(ChannelCapacity));
            RequirePositive(MaxDegreeOfParallelism, nameof(MaxDegreeOfParallelism));
            RequirePositive(DefaultMaxAttempts, nameof(DefaultMaxAttempts));
            RequirePositive(LeaseDuration, nameof(LeaseDuration));
            RequirePositive(LeaseRenewalInterval, nameof(LeaseRenewalInterval));
            RequirePositive(PollIntervalMin, nameof(PollIntervalMin));

            if (LeaseRenewalInterval >= LeaseDuration)
            {
                throw new ArgumentOutOfRangeException(nameof(LeaseRenewalInterval), "LeaseRenewalInterval must be shorter than LeaseDuration.");
            }

            if (PollIntervalMax < PollIntervalMin)
            {
                throw new ArgumentOutOfRangeException(nameof(PollIntervalMax), "PollIntervalMax must be greater than or equal to PollIntervalMin.");
            }

            if (ShutdownDrainTimeout < TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(ShutdownDrainTimeout), "ShutdownDrainTimeout must not be negative.");
            }

            RequireMaxTimerDelay(LeaseDuration, nameof(LeaseDuration));
            RequireMaxTimerDelay(LeaseRenewalInterval, nameof(LeaseRenewalInterval));
            RequireMaxTimerDelay(PollIntervalMin, nameof(PollIntervalMin));
            RequireMaxTimerDelay(PollIntervalMax, nameof(PollIntervalMax));
            RequireMaxTimerDelay(ShutdownDrainTimeout, nameof(ShutdownDrainTimeout));

            if (RetryBackoff is null)
            {
                throw new ArgumentException("RetryBackoff must be provided.", nameof(RetryBackoff));
            }

            RetryBackoff.Validate();
        }

        private static void RequirePositive(int value, string name)
        {
            if (value <= 0)
            {
                throw new ArgumentOutOfRangeException(name, name + " must be greater than zero.");
            }
        }

        private static void RequirePositive(TimeSpan value, string name)
        {
            if (value <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(name, name + " must be greater than zero.");
            }
        }

        private static void RequireMaxTimerDelay(TimeSpan value, string name)
        {
            if (value.TotalMilliseconds > int.MaxValue)
            {
                throw new ArgumentOutOfRangeException(name, name + " must not exceed Int32.MaxValue milliseconds.");
            }
        }
    }
}
