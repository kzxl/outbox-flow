using System;
using System.Threading;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Lease guard used by the relay while a handler runs: either a per-message <see cref="LeaseRenewer"/> or a
    /// <see cref="BatchLeaseRegistration"/> of a <see cref="BatchLeaseCoordinator"/>.
    /// </summary>
    internal interface ILeaseHandle : IAsyncDisposable
    {
        /// <summary>Gets the token passed to the handler.</summary>
        CancellationToken Token { get; }

        /// <summary>Gets a value indicating whether the lease has been lost.</summary>
        bool LeaseLost { get; }
    }
}
