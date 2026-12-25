using System;
using System.Threading;
using System.Threading.Tasks;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Durable record of processed idempotency keys, used to suppress duplicate processing per consumer.
    /// </summary>
    public interface IInboxStore
    {
        /// <summary>
        /// Atomically records ownership of (<paramref name="consumerName"/>, <paramref name="idempotencyKey"/>).
        /// </summary>
        /// <param name="consumerName">Logical consumer scope of the key.</param>
        /// <param name="idempotencyKey">Idempotency key.</param>
        /// <param name="messageId">
        /// Identifier of the message acquiring the key. Acquisition is re-entrant for the same message, so retries of
        /// a message that already owns the key are not treated as duplicates.
        /// </param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>
        /// <see langword="true"/> when the key was newly recorded or is already owned by <paramref name="messageId"/>;
        /// <see langword="false"/> when another message already owns the key (duplicate).
        /// </returns>
        Task<bool> TryAcquireAsync(
            string consumerName,
            string idempotencyKey,
            Guid messageId,
            CancellationToken cancellationToken = default);

        /// <summary>Removes records acquired before <paramref name="olderThanUtc"/>.</summary>
        /// <param name="olderThanUtc">Exclusive UTC cutoff.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The number of removed records.</returns>
        Task<int> PruneAsync(DateTime olderThanUtc, CancellationToken cancellationToken = default);

        /// <summary>Creates the storage schema when it does not already exist. Must be idempotent.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the schema is available.</returns>
        Task EnsureSchemaAsync(CancellationToken cancellationToken = default);
    }
}
