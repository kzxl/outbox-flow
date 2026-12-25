using System;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// A durable message stored in the transactional outbox and relayed to a handler by topic.
    /// </summary>
    public sealed class OutboxMessage
    {
        /// <summary>Store-assigned surrogate key. Zero until the message has been enqueued.</summary>
        public long Id { get; set; }

        /// <summary>Globally unique message identifier. Stores assign a new value when it is <see cref="Guid.Empty"/>.</summary>
        public Guid MessageId { get; set; }

        /// <summary>Optional tenant partition key.</summary>
        public string? TenantId { get; set; }

        /// <summary>Routing key used to resolve the handler.</summary>
        public string Topic { get; set; } = string.Empty;

        /// <summary>Serialized JSON payload.</summary>
        public string PayloadJson { get; set; } = string.Empty;

        /// <summary>Optional serialized JSON object of message headers.</summary>
        public string? HeadersJson { get; set; }

        /// <summary>Optional key used by inbox deduplication to suppress duplicate processing.</summary>
        public string? IdempotencyKey { get; set; }

        /// <summary>Optional correlation identifier propagated for tracing.</summary>
        public string? CorrelationId { get; set; }

        /// <summary>Current lifecycle state.</summary>
        public OutboxMessageStatus Status { get; set; }

        /// <summary>Number of times the message has been claimed for processing.</summary>
        public int AttemptCount { get; set; }

        /// <summary>Maximum number of attempts before the message is dead-lettered. Values &lt;= 0 mean "use the configured default".</summary>
        public int MaxAttempts { get; set; }

        /// <summary>UTC timestamp at which the message was enqueued.</summary>
        public DateTime CreatedUtc { get; set; }

        /// <summary>Optional UTC timestamp before which the message must not be processed.</summary>
        public DateTime? ScheduledUtc { get; set; }

        /// <summary>UTC timestamp at which the message becomes eligible for the next claim.</summary>
        public DateTime NextAttemptUtc { get; set; }

        /// <summary>Identifier of the worker currently holding the lease, if any.</summary>
        public string? LockedBy { get; set; }

        /// <summary>UTC timestamp at which the current lease expires, if any.</summary>
        public DateTime? LockedUntilUtc { get; set; }

        /// <summary>UTC timestamp at which the message reached a terminal state.</summary>
        public DateTime? ProcessedUtc { get; set; }

        /// <summary>Error description of the most recent failed attempt.</summary>
        public string? LastError { get; set; }

        /// <summary>
        /// Creates a shallow copy of this instance. All members are immutable values, so the copy is fully independent.
        /// </summary>
        /// <returns>A new <see cref="OutboxMessage"/> with identical member values.</returns>
        public OutboxMessage Clone() => (OutboxMessage)MemberwiseClone();

        /// <inheritdoc />
        public override string ToString() =>
            "OutboxMessage(Id=" + Id + ", Topic=" + Topic + ", Status=" + Status + ", Attempt=" + AttemptCount + ")";
    }
}
