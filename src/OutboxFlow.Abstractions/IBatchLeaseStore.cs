using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Optional capability of an <see cref="IOutboxStore"/> that extends many leases in one round trip.
    /// </summary>
    /// <remarks>
    /// When the store passed to the relay implements this contract, the relay coalesces the lease renewals of all
    /// in-flight messages of a worker into a single periodic call instead of one renewal loop per message.
    /// The ownership rules of <see cref="IOutboxStore.ExtendLeaseAsync"/> apply to every identifier.
    /// </remarks>
    public interface IBatchLeaseStore
    {
        /// <summary>Extends the active leases of several messages to "now + <paramref name="leaseDuration"/>".</summary>
        /// <param name="ids">Message identifiers. Duplicates are ignored.</param>
        /// <param name="workerId">Identifier of the worker that owns the leases.</param>
        /// <param name="leaseDuration">New lease duration measured from the store's current time.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>
        /// A map containing every requested identifier: <see langword="true"/> when the lease was still owned and has been
        /// extended; <see langword="false"/> when the lease is lost.
        /// </returns>
        Task<IReadOnlyDictionary<long, bool>> ExtendLeaseBatchAsync(
            IReadOnlyList<long> ids,
            string workerId,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default);
    }
}
