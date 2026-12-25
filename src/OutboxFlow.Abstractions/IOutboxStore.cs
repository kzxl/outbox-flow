using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Durable storage for outbox messages with lease-based claiming.
    /// </summary>
    /// <remarks>
    /// All lease-sensitive operations (<see cref="MarkSucceededAsync"/>, <see cref="MarkFailedAsync"/>,
    /// <see cref="MoveToDeadLetterAsync"/>, <see cref="ExtendLeaseAsync"/>) must succeed only when the message is in
    /// <see cref="OutboxMessageStatus.Processing"/>, is locked by the given worker, and the lease has not expired.
    /// Timestamps are evaluated using the store's own clock.
    /// </remarks>
    public interface IOutboxStore
    {
        /// <summary>
        /// Persists a new message. When <paramref name="connection"/> and <paramref name="transaction"/> are supplied,
        /// the insert participates in the caller's transaction so that the message commits atomically with business data.
        /// </summary>
        /// <param name="message">Message to enqueue. Its <see cref="OutboxMessage.Id"/> is assigned on success.</param>
        /// <param name="connection">Optional open connection owned by the caller.</param>
        /// <param name="transaction">Optional ambient transaction owned by the caller.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The store-assigned identifier.</returns>
        Task<long> EnqueueAsync(
            OutboxMessage message,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Persists several messages, optionally within the caller's transaction.
        /// </summary>
        /// <param name="messages">Messages to enqueue.</param>
        /// <param name="connection">Optional open connection owned by the caller.</param>
        /// <param name="transaction">Optional ambient transaction owned by the caller.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The number of messages persisted.</returns>
        Task<int> EnqueueBatchAsync(
            IReadOnlyList<OutboxMessage> messages,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Atomically claims up to <paramref name="batchSize"/> due messages (status <see cref="OutboxMessageStatus.Pending"/>
        /// or <see cref="OutboxMessageStatus.RetryScheduled"/>, <see cref="OutboxMessage.NextAttemptUtc"/> reached and
        /// <see cref="OutboxMessage.ScheduledUtc"/> reached), sets them to <see cref="OutboxMessageStatus.Processing"/>,
        /// assigns the lease to <paramref name="workerId"/>, and increments <see cref="OutboxMessage.AttemptCount"/>.
        /// </summary>
        /// <param name="workerId">Identifier of the claiming worker.</param>
        /// <param name="batchSize">Maximum number of messages to claim.</param>
        /// <param name="leaseDuration">Lease duration granted to the worker.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The claimed messages, in claim order.</returns>
        Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(
            string workerId,
            int batchSize,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default);

        /// <summary>Marks a leased message as succeeded and releases the lease.</summary>
        /// <param name="id">Message identifier.</param>
        /// <param name="workerId">Identifier of the worker that owns the lease.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns><see langword="true"/> when the lease was still owned and the transition was applied.</returns>
        Task<bool> MarkSucceededAsync(long id, string workerId, CancellationToken cancellationToken = default);

        /// <summary>
        /// Records a failed attempt, schedules the next attempt after <paramref name="retryDelay"/>, and releases the lease.
        /// </summary>
        /// <param name="id">Message identifier.</param>
        /// <param name="workerId">Identifier of the worker that owns the lease.</param>
        /// <param name="retryDelay">Delay before the message becomes claimable again.</param>
        /// <param name="error">Error description recorded on the message.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns><see langword="true"/> when the lease was still owned and the transition was applied.</returns>
        Task<bool> MarkFailedAsync(
            long id,
            string workerId,
            TimeSpan retryDelay,
            string? error,
            CancellationToken cancellationToken = default);

        /// <summary>Moves a leased message to the dead-letter queue and releases the lease.</summary>
        /// <param name="id">Message identifier.</param>
        /// <param name="workerId">Identifier of the worker that owns the lease.</param>
        /// <param name="reason">Reason recorded on the dead-letter entry.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns><see langword="true"/> when the lease was still owned and the transition was applied.</returns>
        Task<bool> MoveToDeadLetterAsync(
            long id,
            string workerId,
            string reason,
            CancellationToken cancellationToken = default);

        /// <summary>Extends an active lease to "now + <paramref name="leaseDuration"/>".</summary>
        /// <param name="id">Message identifier.</param>
        /// <param name="workerId">Identifier of the worker that owns the lease.</param>
        /// <param name="leaseDuration">New lease duration measured from the store's current time.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns><see langword="true"/> when the lease was still owned and has been extended; otherwise the lease is lost.</returns>
        Task<bool> ExtendLeaseAsync(
            long id,
            string workerId,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Returns messages whose lease has expired (for example, after a worker crash) to
        /// <see cref="OutboxMessageStatus.RetryScheduled"/> so they can be claimed again.
        /// </summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The number of reclaimed messages.</returns>
        Task<int> ReclaimExpiredLeasesAsync(CancellationToken cancellationToken = default);

        /// <summary>Creates the storage schema when it does not already exist. Must be idempotent.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the schema is available.</returns>
        Task EnsureSchemaAsync(CancellationToken cancellationToken = default);
    }
}
