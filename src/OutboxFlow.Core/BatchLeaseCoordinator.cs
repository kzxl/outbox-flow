using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Worker-level lease renewal that extends the leases of all registered in-flight messages with one
    /// <see cref="IBatchLeaseStore.ExtendLeaseBatchAsync"/> call per renewal interval.
    /// </summary>
    /// <remarks>
    /// <list type="bullet">
    /// <item><description>Only the registrations whose identifier is reported as <see langword="false"/> are marked as lost
    /// and have their token cancelled; all other registrations are unaffected.</description></item>
    /// <item><description>A store failure is treated as transient: renewal is retried on the next tick, and a registration
    /// is marked as lost only when no renewal has succeeded for a full lease duration since it was last confirmed.</description></item>
    /// <item><description>Disposing a registration removes it from the next renewal and waits for any renewal that is
    /// already in flight, so no renewal is issued after a registration has been disposed.</description></item>
    /// <item><description>Disposing the coordinator stops the renewal loop; it never cancels registration tokens.</description></item>
    /// </list>
    /// </remarks>
    public sealed class BatchLeaseCoordinator : IAsyncDisposable, IDisposable
    {
        private readonly IBatchLeaseStore _store;
        private readonly string _workerId;
        private readonly TimeSpan _leaseDuration;
        private readonly TimeSpan _renewalInterval;
        private readonly object _registrationsGate = new object();
        private readonly Dictionary<long, Registration> _registrations = new Dictionary<long, Registration>();
        private readonly SemaphoreSlim _renewGate = new SemaphoreSlim(1, 1);
        private readonly Stopwatch _clock = Stopwatch.StartNew();
        private readonly CancellationTokenSource _loopCts = new CancellationTokenSource();
        private readonly Task _loop;
        private int _disposed;
        private long _renewalRounds;
        private Exception? _lastError;

        /// <summary>Starts the renewal loop.</summary>
        /// <param name="store">Store renewing the leases.</param>
        /// <param name="workerId">Lease owner.</param>
        /// <param name="leaseDuration">Lease duration requested on each renewal.</param>
        /// <param name="renewalInterval">Interval between renewals; must be shorter than <paramref name="leaseDuration"/>.</param>
        public BatchLeaseCoordinator(IBatchLeaseStore store, string workerId, TimeSpan leaseDuration, TimeSpan renewalInterval)
        {
            _store = Guard.NotNull(store, nameof(store));
            _workerId = Guard.NotNullOrWhiteSpace(workerId, nameof(workerId));
            _leaseDuration = Guard.Positive(leaseDuration, nameof(leaseDuration));
            _renewalInterval = Guard.Positive(renewalInterval, nameof(renewalInterval));
            if (renewalInterval >= leaseDuration)
            {
                throw new ArgumentOutOfRangeException(nameof(renewalInterval), "Renewal interval must be shorter than the lease duration.");
            }

            CancellationToken loopToken = _loopCts.Token;
            _loop = Task.Run(() => RunAsync(loopToken), CancellationToken.None);
        }

        /// <summary>Gets the number of renewal calls that completed successfully.</summary>
        public long RenewalRounds => Interlocked.Read(ref _renewalRounds);

        /// <summary>Gets the most recent renewal exception, if any.</summary>
        public Exception? LastError => Volatile.Read(ref _lastError);

        /// <summary>Gets the number of active registrations.</summary>
        public int ActiveCount
        {
            get
            {
                lock (_registrationsGate)
                {
                    return _registrations.Count;
                }
            }
        }

        /// <summary>Registers a leased message for coalesced renewal.</summary>
        /// <param name="messageId">Identifier of the leased message.</param>
        /// <param name="cancellationToken">Parent token; its cancellation cancels the registration token.</param>
        /// <returns>The registration; dispose it as soon as the handler has finished.</returns>
        /// <exception cref="InvalidOperationException">The message is already registered.</exception>
        public BatchLeaseRegistration Register(long messageId, CancellationToken cancellationToken)
        {
            if (!TryRegister(messageId, cancellationToken, out BatchLeaseRegistration? registration))
            {
                throw new InvalidOperationException("Message " + messageId + " is already registered for lease renewal.");
            }

            return registration!;
        }

        /// <summary>Registers a leased message for coalesced renewal unless it is already registered.</summary>
        /// <param name="messageId">Identifier of the leased message.</param>
        /// <param name="cancellationToken">Parent token; its cancellation cancels the registration token.</param>
        /// <param name="registration">The new registration, or <see langword="null"/> when the message is already registered.</param>
        /// <returns><see langword="true"/> when the registration was created.</returns>
        public bool TryRegister(long messageId, CancellationToken cancellationToken, out BatchLeaseRegistration? registration)
        {
            ThrowIfDisposed();
            Registration created = new Registration(this, messageId, _clock.Elapsed, cancellationToken);
            lock (_registrationsGate)
            {
                if (_registrations.ContainsKey(messageId))
                {
                    created.DisposeSource();
                    registration = null;
                    return false;
                }

                _registrations.Add(messageId, created);
            }

            registration = new BatchLeaseRegistration(created);
            return true;
        }

        /// <summary>Runs one renewal round immediately. Intended for tests and diagnostics.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the round has been applied.</returns>
        public Task RenewNowAsync(CancellationToken cancellationToken = default)
        {
            ThrowIfDisposed();
            return RenewOnceAsync(cancellationToken);
        }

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

            // The renewal gate is intentionally not disposed: outstanding registrations may still synchronize on it.
            _loopCts.Dispose();
        }

        /// <inheritdoc />
        public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();

        private void ThrowIfDisposed()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(BatchLeaseCoordinator));
            }
        }

        private async Task RunAsync(CancellationToken loopToken)
        {
            while (!loopToken.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(_renewalInterval, loopToken).ConfigureAwait(false);
                    await RenewOnceAsync(loopToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (loopToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    // RenewOnceAsync handles store failures; this only guards against unexpected infrastructure faults.
                    Volatile.Write(ref _lastError, ex);
                }
            }
        }

        private async Task RenewOnceAsync(CancellationToken cancellationToken)
        {
            await _renewGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            List<Registration> lost = new List<Registration>();
            try
            {
                List<Registration> batch;
                lock (_registrationsGate)
                {
                    batch = new List<Registration>(_registrations.Count);
                    foreach (Registration registration in _registrations.Values)
                    {
                        if (!registration.IsLost)
                        {
                            batch.Add(registration);
                        }
                    }
                }

                if (batch.Count == 0)
                {
                    return;
                }

                long[] ids = new long[batch.Count];
                for (int i = 0; i < ids.Length; i++)
                {
                    ids[i] = batch[i].MessageId;
                }

                IReadOnlyDictionary<long, bool> results;
                try
                {
                    results = await _store
                        .ExtendLeaseBatchAsync(ids, _workerId, _leaseDuration, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    // Transient store failure: keep the leases until they would have expired anyway.
                    Volatile.Write(ref _lastError, ex);
                    TimeSpan now = _clock.Elapsed;
                    foreach (Registration registration in batch)
                    {
                        if (now - registration.LastConfirmed >= _leaseDuration)
                        {
                            lost.Add(registration);
                        }
                    }

                    return;
                }

                Interlocked.Increment(ref _renewalRounds);
                TimeSpan confirmedAt = _clock.Elapsed;
                foreach (Registration registration in batch)
                {
                    if (results.TryGetValue(registration.MessageId, out bool extended))
                    {
                        if (extended)
                        {
                            registration.LastConfirmed = confirmedAt;
                        }
                        else
                        {
                            lost.Add(registration);
                        }
                    }
                }
            }
            finally
            {
                // Cancellation runs while the gate is held so that a registration disposed from a cancellation callback
                // waits for this round instead of racing with it.
                foreach (Registration registration in lost)
                {
                    registration.MarkLost();
                }

                _renewGate.Release();
            }
        }

        private void Remove(Registration registration)
        {
            lock (_registrationsGate)
            {
                if (_registrations.TryGetValue(registration.MessageId, out Registration? current)
                    && ReferenceEquals(current, registration))
                {
                    _registrations.Remove(registration.MessageId);
                }
            }
        }

        internal sealed class Registration
        {
            private readonly BatchLeaseCoordinator _owner;
            private readonly CancellationTokenSource _cts;
            private int _lost;
            private int _disposed;
            private long _lastConfirmedTicks;

            public Registration(BatchLeaseCoordinator owner, long messageId, TimeSpan registeredAt, CancellationToken parentToken)
            {
                _owner = owner;
                MessageId = messageId;
                _lastConfirmedTicks = registeredAt.Ticks;
                _cts = CancellationTokenSource.CreateLinkedTokenSource(parentToken);
                Token = _cts.Token;
            }

            public long MessageId { get; }

            public CancellationToken Token { get; }

            public bool IsLost => Volatile.Read(ref _lost) != 0;

            public TimeSpan LastConfirmed
            {
                get => TimeSpan.FromTicks(Interlocked.Read(ref _lastConfirmedTicks));
                set => Interlocked.Exchange(ref _lastConfirmedTicks, value.Ticks);
            }

            public void MarkLost()
            {
                if (Volatile.Read(ref _disposed) != 0 || Interlocked.Exchange(ref _lost, 1) != 0)
                {
                    return;
                }

                try
                {
                    _cts.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // Disposal waits for the renewal round, so this is defensive only.
                }
            }

            public async ValueTask DisposeAsync()
            {
                if (Interlocked.Exchange(ref _disposed, 1) != 0)
                {
                    return;
                }

                _owner.Remove(this);

                // Wait for a renewal round that may still include this registration.
                await _owner._renewGate.WaitAsync().ConfigureAwait(false);
                _owner._renewGate.Release();
                _cts.Dispose();
            }

            public void DisposeSource() => _cts.Dispose();
        }
    }

    /// <summary>
    /// A message registered with a <see cref="BatchLeaseCoordinator"/>.
    /// </summary>
    public sealed class BatchLeaseRegistration : IAsyncDisposable, ILeaseHandle
    {
        private readonly BatchLeaseCoordinator.Registration _registration;

        internal BatchLeaseRegistration(BatchLeaseCoordinator.Registration registration)
        {
            _registration = registration;
        }

        /// <summary>Gets the message identifier.</summary>
        public long MessageId => _registration.MessageId;

        /// <summary>Token to pass to the handler. Cancelled when the lease is lost or the parent token is cancelled.</summary>
        public CancellationToken Token => _registration.Token;

        /// <summary>Gets a value indicating whether the lease has been lost.</summary>
        public bool LeaseLost => _registration.IsLost;

        /// <summary>Stops renewing this lease. Does not cancel <see cref="Token"/>.</summary>
        /// <returns>A task that completes when no renewal of this lease is in flight.</returns>
        public ValueTask DisposeAsync() => _registration.DisposeAsync();
    }
}
