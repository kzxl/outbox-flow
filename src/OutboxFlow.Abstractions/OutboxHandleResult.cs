using System;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Result returned by a handler or middleware for a single processing attempt.
    /// </summary>
    public readonly struct OutboxHandleResult
    {
        private OutboxHandleResult(OutboxHandleOutcome outcome, TimeSpan? retryDelay, string? error)
        {
            Outcome = outcome;
            RetryDelay = retryDelay;
            Error = error;
        }

        /// <summary>The reported outcome.</summary>
        public OutboxHandleOutcome Outcome { get; }

        /// <summary>
        /// Explicit retry delay requested by the handler. When <see langword="null"/>, the relay computes the delay
        /// from the configured backoff policy. Only meaningful when <see cref="Outcome"/> is <see cref="OutboxHandleOutcome.Retry"/>.
        /// </summary>
        public TimeSpan? RetryDelay { get; }

        /// <summary>Error description (for retries) or dead-letter reason.</summary>
        public string? Error { get; }

        /// <summary>Indicates that the message was processed successfully.</summary>
        /// <returns>An acknowledgement result.</returns>
        public static OutboxHandleResult Ack() => new OutboxHandleResult(OutboxHandleOutcome.Ack, null, null);

        /// <summary>Requests another attempt.</summary>
        /// <param name="delay">Optional explicit delay; must not be negative. When omitted, the backoff policy applies.</param>
        /// <param name="error">Optional error description recorded on the message.</param>
        /// <returns>A retry result.</returns>
        public static OutboxHandleResult Retry(TimeSpan? delay = null, string? error = null)
        {
            if (delay.HasValue && delay.Value < TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(delay), "Retry delay must not be negative.");
            }

            return new OutboxHandleResult(OutboxHandleOutcome.Retry, delay, error);
        }

        /// <summary>Requests that the message be moved to the dead-letter queue.</summary>
        /// <param name="reason">Reason recorded on the dead-letter entry.</param>
        /// <returns>A dead-letter result.</returns>
        public static OutboxHandleResult DeadLetter(string reason)
        {
            if (reason is null)
            {
                throw new ArgumentNullException(nameof(reason));
            }

            return new OutboxHandleResult(OutboxHandleOutcome.DeadLetter, null, reason);
        }

        /// <inheritdoc />
        public override string ToString() => Error is null ? Outcome.ToString() : Outcome + ": " + Error;
    }
}
