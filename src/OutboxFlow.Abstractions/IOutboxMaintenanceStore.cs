using System;
using System.Threading;
using System.Threading.Tasks;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Optional retention capability of an <see cref="IOutboxStore"/>: removes messages that reached
    /// <see cref="OutboxMessageStatus.Succeeded"/> so that the outbox table does not grow without bound.
    /// </summary>
    /// <remarks>
    /// Implementations delete in bounded chunks of at most <c>batchSize</c> rows, each chunk committed on its own, so that
    /// pruning never holds one long-running transaction or a large lock footprint. Messages in any other state
    /// (pending, processing, retry scheduled, dead-lettered) are never removed.
    /// </remarks>
    public interface IOutboxMaintenanceStore
    {
        /// <summary>
        /// Deletes succeeded messages whose <see cref="OutboxMessage.ProcessedUtc"/> is earlier than
        /// <paramref name="olderThanUtc"/>.
        /// </summary>
        /// <param name="olderThanUtc">Exclusive UTC cutoff on <see cref="OutboxMessage.ProcessedUtc"/>.</param>
        /// <param name="batchSize">Maximum number of rows deleted per chunk; must be greater than zero.</param>
        /// <param name="cancellationToken">Cancellation token, observed between chunks.</param>
        /// <returns>The total number of deleted messages.</returns>
        Task<int> PruneSucceededAsync(DateTime olderThanUtc, int batchSize, CancellationToken cancellationToken = default);
    }
}
