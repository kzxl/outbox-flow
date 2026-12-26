using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Background loop that periodically extends the lease of a message while its handler runs.
    /// </summary>
    /// <remarks>
    /// When the store reports that the lease is no longer owned, or when renewals keep failing for longer than the
    /// lease duration, <see cref="LeaseLost"/> becomes <see langword="true"/> and <see cref="Token"/> is cancelled so the
    /// handler can stop work that another worker may now be repeating. Disposal stops the loop without cancelling
    /// <see cref="Token"/>.
    /// </remarks>
    public sealed class LeaseRenewer : IAsyncDisposable, IDisposable, ILeaseHandle
    {
        private readonly IOutboxStore _store;
        private readonly long _messageId;
        private readonly string _workerId;
        private readonly TimeSpan _leaseDuration;
        private readonly TimeSpan _renewalInterval;
        private readonly CancellationTokenSource _leaseCts;
        private readonly CancellationTokenSource _loopCts;
        private readonly Task _loop;
        private int _leaseLost;
        private int _disposed;
        private int _renewalCount;
        private Exception? _lastError;

        /// <summary>Starts renewing the lease of a message.</summary>
        /// <param name="store">Outbox store holding the lease.</param>
        /// <param name="messageId">Identifier of the leased message.</param>
        /// <param name="workerId">Lease owner.</param>
        /// <param name="leaseDuration">Lease duration requested on each renewal.</param>
        /// <param name="renewalInterval">Interval between renewals; must be shorter than <paramref name="leaseDuration"/>.</param>
        /// <param name="cancellationToken">Parent token. Its cancellation stops renewal and cancels <see cref="Token"/>.</param>
        public LeaseRenewer(
            IOutboxStore store,
            long messageId,
            string workerId,
            TimeSpan leaseDuration,
            TimeSpan renewalInterval,
            CancellationToken cancellationToken)
        {
            _store = Guard.NotNull(store, nameof(store));
            _workerId = Guard.NotNullOrWhiteSpace(workerId, nameof(workerId));
            _leaseDuration = Guard.Positive(leaseDuration, nameof(leaseDuration));
            _renewalInterval = Guard.Positive(renewalInterval, nameof(renewalInterval));
            if (renewalInterval >= leaseDuration)
            {
                throw new ArgumentOutOfRangeException(nameof(renewalInterval), "Renewal interval must be shorter than the lease duration.");
            }

            _messageId = messageId;
            _leaseCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            _loopCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            Token = _leaseCts.Token;
            CancellationToken loopToken = _loopCts.Token;
            _loop = Task.Run(() => RunAsync(loopToken), CancellationToken.None);
        }

        /// <summary>Token to pass to the handler. Cancelled when the lease is lost or the parent token is cancelled.</summary>
        public CancellationToken Token { get; }

        /// <summary>Gets a value indicating whether the lease has been lost.</summary>
        public bool LeaseLost => Volatile.Read(ref _leaseLost) != 0;

        /// <summary>Gets the number of successful renewals.</summary>
        public int RenewalCount => Volatile.Read(ref _renewalCount);

        /// <summary>Gets the most recent renewal exception, if any.</summary>
        public Exception? LastError => Volatile.Read(ref _lastError);

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            _loopCts.Cancel();
            try
            {
                await _loop.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected when the loop is cancelled.
            }

            _loopCts.Dispose();
            _leaseCts.Dispose();
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            _loopCts.Cancel();
            try
            {
                _loop.GetAwaiter().GetResult();
            }
            catch (OperationCanceledException)
            {
                // Expected when the loop is cancelled.
            }

            _loopCts.Dispose();
            _leaseCts.Dispose();
        }

        private async Task RunAsync(CancellationToken loopToken)
        {
            Stopwatch clock = Stopwatch.StartNew();
            TimeSpan lastSuccess = TimeSpan.Zero;

            while (!loopToken.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(_renewalInterval, loopToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }

                bool extended;
                try
                {
                    extended = await _store.ExtendLeaseAsync(_messageId, _workerId, _leaseDuration, loopToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (loopToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    // Transient store failure: keep trying until the lease would have expired anyway.
                    Volatile.Write(ref _lastError, ex);
                    if (clock.Elapsed - lastSuccess >= _leaseDuration)
                    {
                        MarkLost();
                        return;
                    }

                    continue;
                }

                if (!extended)
                {
                    MarkLost();
                    return;
                }

                Interlocked.Increment(ref _renewalCount);
                lastSuccess = clock.Elapsed;
            }
        }

        private void MarkLost()
        {
            if (Interlocked.Exchange(ref _leaseLost, 1) != 0)
            {
                return;
            }

            try
            {
                _leaseCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // Disposal waits for the loop before disposing, so this is defensive only.
            }
        }
    }
}
