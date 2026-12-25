using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Operational access to the dead-letter queue: inspection, replay, and purge.
    /// </summary>
    public interface IDeadLetterOperator
    {
        /// <summary>Lists dead-letter entries, most recent first.</summary>
        /// <param name="topic">Optional topic filter (case-insensitive).</param>
        /// <param name="skip">Number of entries to skip.</param>
        /// <param name="take">Maximum number of entries to return.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The matching entries.</returns>
        Task<IReadOnlyList<DeadLetterEntry>> ListAsync(
            string? topic = null,
            int skip = 0,
            int take = 100,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Re-queues the originating message of a dead-letter entry for immediate processing with a reset attempt counter.
        /// </summary>
        /// <param name="deadLetterId">The <see cref="DeadLetterEntry.Id"/> to replay.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns><see langword="true"/> when the entry existed, had not been replayed, and was re-queued.</returns>
        Task<bool> ReplayAsync(long deadLetterId, CancellationToken cancellationToken = default);

        /// <summary>Replays every entry that has not been replayed yet.</summary>
        /// <param name="topic">Optional topic filter (case-insensitive).</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The number of replayed entries.</returns>
        Task<int> ReplayAllAsync(string? topic = null, CancellationToken cancellationToken = default);

        /// <summary>Permanently deletes dead-letter entries.</summary>
        /// <param name="olderThanUtc">Optional exclusive UTC cutoff on <see cref="DeadLetterEntry.DeadLetteredUtc"/>; <see langword="null"/> purges all entries.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The number of purged entries.</returns>
        Task<int> PurgeAsync(DateTime? olderThanUtc = null, CancellationToken cancellationToken = default);
    }
}
