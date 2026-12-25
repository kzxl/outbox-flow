using System;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Snapshot of an outbox message at the moment it was moved to the dead-letter queue.
    /// </summary>
    public sealed class DeadLetterEntry
    {
        /// <summary>Store-assigned key of the dead-letter entry. Used by <see cref="IDeadLetterOperator"/> operations.</summary>
        public long Id { get; set; }

        /// <summary>Surrogate key (<see cref="OutboxMessage.Id"/>) of the originating outbox message.</summary>
        public long OutboxMessageId { get; set; }

        /// <summary>Globally unique identifier of the originating message.</summary>
        public Guid MessageId { get; set; }

        /// <summary>Optional tenant partition key.</summary>
        public string? TenantId { get; set; }

        /// <summary>Routing key of the originating message.</summary>
        public string Topic { get; set; } = string.Empty;

        /// <summary>Serialized JSON payload.</summary>
        public string PayloadJson { get; set; } = string.Empty;

        /// <summary>Optional serialized JSON headers.</summary>
        public string? HeadersJson { get; set; }

        /// <summary>Optional idempotency key.</summary>
        public string? IdempotencyKey { get; set; }

        /// <summary>Optional correlation identifier.</summary>
        public string? CorrelationId { get; set; }

        /// <summary>Number of attempts performed before dead-lettering.</summary>
        public int AttemptCount { get; set; }

        /// <summary>Maximum number of attempts configured for the message.</summary>
        public int MaxAttempts { get; set; }

        /// <summary>UTC timestamp at which the originating message was enqueued.</summary>
        public DateTime CreatedUtc { get; set; }

        /// <summary>Error description of the most recent failed attempt.</summary>
        public string? LastError { get; set; }

        /// <summary>Reason the message was dead-lettered.</summary>
        public string Reason { get; set; } = string.Empty;

        /// <summary>UTC timestamp at which the message was dead-lettered.</summary>
        public DateTime DeadLetteredUtc { get; set; }

        /// <summary>UTC timestamp at which the entry was replayed, or <see langword="null"/> if it has not been replayed.</summary>
        public DateTime? ReplayedUtc { get; set; }

        /// <summary>Creates an independent copy of this entry.</summary>
        /// <returns>A new <see cref="DeadLetterEntry"/> with identical member values.</returns>
        public DeadLetterEntry Clone() => (DeadLetterEntry)MemberwiseClone();

        /// <summary>
        /// Creates a dead-letter snapshot from an outbox message.
        /// </summary>
        /// <param name="message">The message being dead-lettered.</param>
        /// <param name="reason">Reason for dead-lettering.</param>
        /// <param name="deadLetteredUtc">UTC timestamp of the transition.</param>
        /// <returns>A new <see cref="DeadLetterEntry"/>.</returns>
        public static DeadLetterEntry FromMessage(OutboxMessage message, string reason, DateTime deadLetteredUtc)
        {
            if (message is null)
            {
                throw new ArgumentNullException(nameof(message));
            }

            return new DeadLetterEntry
            {
                OutboxMessageId = message.Id,
                MessageId = message.MessageId,
                TenantId = message.TenantId,
                Topic = message.Topic,
                PayloadJson = message.PayloadJson,
                HeadersJson = message.HeadersJson,
                IdempotencyKey = message.IdempotencyKey,
                CorrelationId = message.CorrelationId,
                AttemptCount = message.AttemptCount,
                MaxAttempts = message.MaxAttempts,
                CreatedUtc = message.CreatedUtc,
                LastError = message.LastError,
                Reason = reason ?? string.Empty,
                DeadLetteredUtc = deadLetteredUtc,
            };
        }
    }
}
