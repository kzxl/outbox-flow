using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// High-level producer API: builds an <see cref="OutboxMessage"/>, propagates the current trace context, enqueues the
    /// message (optionally inside the caller's transaction), and wakes the relay when it is safe to do so.
    /// </summary>
    public interface IOutboxPublisher
    {
        /// <summary>Publishes a prepared message.</summary>
        /// <param name="message">Message to enqueue. Store-assigned values are written back to it.</param>
        /// <param name="connection">Optional open connection owned by the caller.</param>
        /// <param name="transaction">Optional ambient transaction owned by the caller.</param>
        /// <param name="options">
        /// Optional publish options. Only <see cref="OutboxPublishOptions.NotifyMode"/> and
        /// <see cref="OutboxPublishOptions.PropagateTraceContext"/> apply to a prepared message.
        /// </param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The store-assigned identifier.</returns>
        Task<long> PublishAsync(
            OutboxMessage message,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            OutboxPublishOptions? options = null,
            CancellationToken cancellationToken = default);

        /// <summary>Serializes <paramref name="payload"/> to JSON and publishes it to <paramref name="topic"/>.</summary>
        /// <typeparam name="T">Payload type.</typeparam>
        /// <param name="topic">Routing key.</param>
        /// <param name="payload">Payload to serialize.</param>
        /// <param name="connection">Optional open connection owned by the caller.</param>
        /// <param name="transaction">Optional ambient transaction owned by the caller.</param>
        /// <param name="options">Optional envelope and notification options.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The store-assigned identifier.</returns>
        Task<long> PublishAsync<T>(
            string topic,
            T payload,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            OutboxPublishOptions? options = null,
            CancellationToken cancellationToken = default);
    }

    /// <summary>
    /// Controls when <see cref="IOutboxPublisher"/> calls <see cref="IOutboxSignal.Notify"/>.
    /// </summary>
    public enum OutboxNotifyMode
    {
        /// <summary>
        /// Notify only when no explicit transaction is supplied (the insert is already durable). With an explicit
        /// transaction the caller notifies after commit, for example through <see cref="IOutboxSignal.Notify"/>.
        /// </summary>
        Auto = 0,

        /// <summary>
        /// Notify immediately, even inside an explicit transaction. The caller accepts that the relay may wake before the
        /// commit and find nothing, which is harmless; the message is picked up by the next poll.
        /// </summary>
        Immediate = 1,

        /// <summary>Never notify; the relay discovers the message on its next poll.</summary>
        None = 2,
    }

    /// <summary>
    /// Envelope and notification options of <see cref="IOutboxPublisher"/>.
    /// </summary>
    public sealed class OutboxPublishOptions
    {
        /// <summary>Optional message identifier; a new value is assigned when omitted.</summary>
        public Guid? MessageId { get; set; }

        /// <summary>Optional tenant partition key.</summary>
        public string? TenantId { get; set; }

        /// <summary>Optional inbox deduplication key.</summary>
        public string? IdempotencyKey { get; set; }

        /// <summary>Optional correlation identifier.</summary>
        public string? CorrelationId { get; set; }

        /// <summary>Optional per-message attempt limit (values &lt;= 0 use the store default).</summary>
        public int MaxAttempts { get; set; }

        /// <summary>Optional earliest processing time (delayed delivery).</summary>
        public DateTime? ScheduledUtc { get; set; }

        /// <summary>Optional string headers written to <see cref="OutboxMessage.HeadersJson"/> as a JSON object.</summary>
        public IDictionary<string, string>? Headers { get; set; }

        /// <summary>When to notify the relay. Default: <see cref="OutboxNotifyMode.Auto"/>.</summary>
        public OutboxNotifyMode NotifyMode { get; set; } = OutboxNotifyMode.Auto;

        /// <summary>
        /// When <see langword="true"/>, the W3C <c>traceparent</c> and <c>tracestate</c> of the current activity are added to
        /// the headers (existing header values are never overwritten). Default: <see langword="true"/>.
        /// </summary>
        public bool PropagateTraceContext { get; set; } = true;
    }
}
