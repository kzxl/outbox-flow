namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Lifecycle state of an <see cref="OutboxMessage"/>.
    /// </summary>
    public enum OutboxMessageStatus
    {
        /// <summary>The message is waiting to be claimed for its first attempt.</summary>
        Pending = 0,

        /// <summary>The message is leased by a worker and is being processed.</summary>
        Processing = 1,

        /// <summary>A previous attempt failed; the message becomes claimable at <see cref="OutboxMessage.NextAttemptUtc"/>.</summary>
        RetryScheduled = 2,

        /// <summary>The message was processed successfully.</summary>
        Succeeded = 3,

        /// <summary>The message was moved to the dead-letter queue and will not be retried automatically.</summary>
        DeadLettered = 4,
    }
}
