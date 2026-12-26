using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Relays outbox messages from an <see cref="IOutboxStore"/> to registered handlers.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A single producer polls the store with an adaptive interval (reset to <see cref="OutboxOptions.PollIntervalMin"/>
    /// while messages flow or a signal arrives, doubled up to <see cref="OutboxOptions.PollIntervalMax"/> while idle) and
    /// writes claimed messages into a bounded channel (<see cref="BoundedChannelFullMode.Wait"/>), providing back-pressure.
    /// <see cref="OutboxOptions.MaxDegreeOfParallelism"/> consumers process messages through the middleware pipeline while
    /// leases are kept alive: by one <see cref="BatchLeaseCoordinator"/> per run when the store implements
    /// <see cref="IBatchLeaseStore"/> (and <see cref="OutboxOptions.UseBatchLeaseRenewal"/> is enabled), otherwise by one
    /// <see cref="LeaseRenewer"/> per message.
    /// </para>
    /// <para>
    /// Delivery is at-least-once. <see cref="StopAsync"/> stops polling, drains buffered and in-flight messages for up to
    /// <see cref="OutboxOptions.ShutdownDrainTimeout"/>, then cancels handlers. Messages left unprocessed remain leased
    /// and are reclaimed after their lease expires.
    /// </para>
    /// </remarks>
    public sealed class OutboxRelayEngine : IAsyncDisposable, IDisposable
    {
        private static readonly TimeSpan ForcedStopGracePeriod = TimeSpan.FromSeconds(5);

        private readonly IOutboxStore _store;
        private readonly OutboxHandlerRegistry _registry;
        private readonly OutboxOptions _options;
        private readonly IOutboxSignal _signal;
        private readonly InMemoryOutboxSignal? _ownedSignal;
        private readonly IOutboxMiddleware[] _middlewares;
        private readonly ITimeProvider _timeProvider;
        private readonly RetryBackoffCalculator _backoff;
        private readonly object _lifecycleGate = new object();

        private RunState? _run;
        private int _disposed;

        private long _totalClaimed;
        private long _totalSucceeded;
        private long _totalRetried;
        private long _totalDeadLettered;
        private long _totalLeasesLost;
        private long _totalErrors;
        private int _inFlight;
        private int _consecutivePollFailures;
        private int _lastClaimCount;
        private long _lastPollTicks;
        private long _startedTicks;
        private long _lastErrorTicks;
        private long _currentPollIntervalTicks;
        private string? _lastError;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="store">Outbox store.</param>
        /// <param name="registry">Handler registry.</param>
        /// <param name="options">Relay options; validated on construction.</param>
        /// <param name="signal">Optional wake-up signal shared with producers. When omitted, an internal signal is used.</param>
        /// <param name="middlewares">Optional middleware, executed in the given order around the handler.</param>
        /// <param name="inboxStore">Inbox store; required when <see cref="OutboxOptions.EnableInboxDeduplication"/> is enabled.</param>
        /// <param name="timeProvider">Clock; defaults to the system clock.</param>
        public OutboxRelayEngine(
            IOutboxStore store,
            OutboxHandlerRegistry registry,
            OutboxOptions options,
            IOutboxSignal? signal = null,
            IEnumerable<IOutboxMiddleware>? middlewares = null,
            IInboxStore? inboxStore = null,
            ITimeProvider? timeProvider = null)
        {
            _store = Guard.NotNull(store, nameof(store));
            _registry = Guard.NotNull(registry, nameof(registry));
            _options = Guard.NotNull(options, nameof(options));
            _options.Validate();

            if (signal is null)
            {
                _ownedSignal = new InMemoryOutboxSignal();
                _signal = _ownedSignal;
            }
            else
            {
                _signal = signal;
            }

            List<IOutboxMiddleware> pipeline = new List<IOutboxMiddleware>();
            if (_options.EnableInboxDeduplication)
            {
                if (inboxStore is null)
                {
                    throw new ArgumentException(
                        "An inbox store is required when inbox deduplication is enabled.",
                        nameof(inboxStore));
                }

                // Deduplication runs first so duplicates short-circuit before any other middleware.
                pipeline.Add(new InboxDeduplicator(inboxStore));
            }

            if (middlewares is not null)
            {
                foreach (IOutboxMiddleware middleware in middlewares)
                {
                    pipeline.Add(Guard.NotNull(middleware, nameof(middlewares)));
                }
            }

            _middlewares = pipeline.ToArray();
            _timeProvider = timeProvider ?? SystemTimeProvider.Instance;
            _backoff = new RetryBackoffCalculator(_options.RetryBackoff);
            _currentPollIntervalTicks = _options.PollIntervalMin.Ticks;
        }

        /// <summary>Raised when the store or relay infrastructure fails unexpectedly.</summary>
        public event EventHandler<OutboxRelayErrorEventArgs>? Error;

        /// <summary>Gets the signal the relay waits on. Call <see cref="IOutboxSignal.Notify"/> after enqueueing to skip poll latency.</summary>
        public IOutboxSignal Signal => _signal;

        /// <summary>Gets the relay options.</summary>
        public OutboxOptions Options => _options;

        /// <summary>Gets the clock used by the relay.</summary>
        public ITimeProvider TimeProvider => _timeProvider;

        /// <summary>Gets the store the relay claims from.</summary>
        public IOutboxStore Store => _store;

        /// <summary>Gets a value indicating whether the background loops are running.</summary>
        public bool IsRunning
        {
            get
            {
                lock (_lifecycleGate)
                {
                    return _run is not null && !_run.Stopping;
                }
            }
        }

        /// <summary>Starts the producer and consumer loops. Returns once the loops are scheduled.</summary>
        /// <param name="cancellationToken">Token that aborts start-up only; it does not stop the loops.</param>
        /// <returns>A completed task.</returns>
        /// <exception cref="InvalidOperationException">The relay is already running.</exception>
        public Task StartAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            lock (_lifecycleGate)
            {
                ThrowIfDisposed();
                if (_run is not null)
                {
                    throw new InvalidOperationException("The relay is already running.");
                }

                Channel<OutboxMessage> channel = Channel.CreateBounded<OutboxMessage>(
                    new BoundedChannelOptions(_options.ChannelCapacity)
                    {
                        FullMode = BoundedChannelFullMode.Wait,
                        SingleWriter = true,
                        SingleReader = false,
                        AllowSynchronousContinuations = false,
                    });

                RunState run = new RunState(channel);
                CancellationToken stopToken = run.StopCts.Token;
                CancellationToken processingToken = run.ProcessingCts.Token;
                BatchLeaseCoordinator? coordinator = CreateLeaseCoordinator();
                run.LeaseCoordinator = coordinator;

                run.Producer = Task.Run(() => ProduceAsync(channel, stopToken, processingToken), CancellationToken.None);
                Task[] consumers = new Task[_options.MaxDegreeOfParallelism];
                for (int i = 0; i < consumers.Length; i++)
                {
                    consumers[i] = Task.Run(() => ConsumeAsync(channel.Reader, coordinator, processingToken), CancellationToken.None);
                }

                run.Consumers = consumers;
                _run = run;
                Interlocked.Exchange(ref _startedTicks, _timeProvider.UtcNow.Ticks);
            }

            return Task.CompletedTask;
        }

        /// <summary>
        /// Stops polling and drains buffered and in-flight messages for up to <see cref="OutboxOptions.ShutdownDrainTimeout"/>,
        /// then cancels the remaining handlers.
        /// </summary>
        /// <param name="cancellationToken">Cancelling this token ends the drain phase early.</param>
        /// <returns>A task that completes when the relay has stopped.</returns>
        public Task StopAsync(CancellationToken cancellationToken = default)
        {
            Task? existingStop;
            RunState? run;
            lock (_lifecycleGate)
            {
                run = _run;
                if (run is null)
                {
                    return Task.CompletedTask;
                }

                if (run.StopTask is not null)
                {
                    existingStop = run.StopTask;
                }
                else
                {
                    run.Stopping = true;
                    run.StopTask = StopCoreAsync(run, cancellationToken);
                    existingStop = run.StopTask;
                }
            }

            return existingStop;
        }

        private async Task StopCoreAsync(RunState run, CancellationToken cancellationToken)
        {
            run.StopCts.Cancel();
            Task all = Task.WhenAll(run.Consumers.Concat(new[] { run.Producer }));

            bool drained = await WaitAsync(all, _options.ShutdownDrainTimeout, cancellationToken).ConfigureAwait(false);
            if (!drained)
            {
                run.ProcessingCts.Cancel();
                drained = await WaitAsync(all, ForcedStopGracePeriod, CancellationToken.None).ConfigureAwait(false);
            }

            // Stop coalesced renewal; abandoned handlers have already been cancelled and their leases will expire.
            if (run.LeaseCoordinator is not null)
            {
                await run.LeaseCoordinator.DisposeAsync().ConfigureAwait(false);
            }

            if (drained)
            {
                // Loops never fault, but observe the task to be safe.
                try
                {
                    await all.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected on forced shutdown.
                }

                run.Dispose();
            }

            // When handlers ignore cancellation the loops are abandoned; their sources are left undisposed on purpose
            // so that late token registrations do not throw.
            lock (_lifecycleGate)
            {
                if (ReferenceEquals(_run, run))
                {
                    _run = null;
                }
            }
        }

        /// <summary>
        /// Performs a single synchronous relay cycle: reclaims expired leases, claims one batch, and processes it with
        /// the configured degree of parallelism. Intended for tests and manual triggering; must not be used while the
        /// relay is running.
        /// </summary>
        /// <param name="cancellationToken">Cancellation token passed to the store and handlers.</param>
        /// <returns>The number of messages claimed.</returns>
        public async Task<int> RunOnceAsync(CancellationToken cancellationToken = default)
        {
            ThrowIfDisposed();
            if (IsRunning)
            {
                throw new InvalidOperationException("RunOnceAsync cannot be used while the relay is running.");
            }

            await _store.ReclaimExpiredLeasesAsync(cancellationToken).ConfigureAwait(false);
            IReadOnlyList<OutboxMessage> batch = await _store
                .ClaimBatchAsync(_options.WorkerId, _options.BatchSize, _options.LeaseDuration, cancellationToken)
                .ConfigureAwait(false);
            RecordPoll(batch.Count);

            if (batch.Count == 0)
            {
                return 0;
            }

            BatchLeaseCoordinator? coordinator = CreateLeaseCoordinator();
            try
            {
                using (SemaphoreSlim gate = new SemaphoreSlim(_options.MaxDegreeOfParallelism, _options.MaxDegreeOfParallelism))
                {
                    Task[] tasks = new Task[batch.Count];
                    for (int i = 0; i < batch.Count; i++)
                    {
                        OutboxMessage message = batch[i];
                        tasks[i] = ProcessWithGateAsync(gate, message, coordinator, cancellationToken);
                    }

                    await Task.WhenAll(tasks).ConfigureAwait(false);
                }
            }
            finally
            {
                if (coordinator is not null)
                {
                    await coordinator.DisposeAsync().ConfigureAwait(false);
                }
            }

            return batch.Count;
        }

        /// <summary>Captures the current health and throughput counters.</summary>
        /// <returns>A new snapshot.</returns>
        public OutboxHealthSnapshot GetHealthSnapshot()
        {
            RunState? run;
            lock (_lifecycleGate)
            {
                run = _run;
            }

            long startedTicks = Interlocked.Read(ref _startedTicks);
            long lastPollTicks = Interlocked.Read(ref _lastPollTicks);
            long lastErrorTicks = Interlocked.Read(ref _lastErrorTicks);

            return new OutboxHealthSnapshot
            {
                WorkerId = _options.WorkerId,
                IsRunning = run is not null && !run.Stopping,
                StartedUtc = ToUtc(startedTicks),
                LastPollUtc = ToUtc(lastPollTicks),
                LastClaimCount = Volatile.Read(ref _lastClaimCount),
                CurrentPollInterval = TimeSpan.FromTicks(Interlocked.Read(ref _currentPollIntervalTicks)),
                ChannelDepth = run is not null && run.Channel.Reader.CanCount ? run.Channel.Reader.Count : 0,
                InFlight = Volatile.Read(ref _inFlight),
                TotalClaimed = Interlocked.Read(ref _totalClaimed),
                TotalSucceeded = Interlocked.Read(ref _totalSucceeded),
                TotalRetried = Interlocked.Read(ref _totalRetried),
                TotalDeadLettered = Interlocked.Read(ref _totalDeadLettered),
                TotalLeasesLost = Interlocked.Read(ref _totalLeasesLost),
                TotalErrors = Interlocked.Read(ref _totalErrors),
                ConsecutivePollFailures = Volatile.Read(ref _consecutivePollFailures),
                LastError = Volatile.Read(ref _lastError),
                LastErrorUtc = ToUtc(lastErrorTicks),
            };
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            _ownedSignal?.Dispose();
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            StopAsync(CancellationToken.None).ConfigureAwait(false).GetAwaiter().GetResult();
            _ownedSignal?.Dispose();
        }

        private static DateTime? ToUtc(long ticks) => ticks == 0 ? (DateTime?)null : new DateTime(ticks, DateTimeKind.Utc);

        private static async Task<bool> WaitAsync(Task task, TimeSpan timeout, CancellationToken cancellationToken)
        {
            if (task.IsCompleted)
            {
                return true;
            }

            using (CancellationTokenSource delayCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
            {
                Task delay = Task.Delay(timeout, delayCts.Token);
                Task completed = await Task.WhenAny(task, delay).ConfigureAwait(false);
                delayCts.Cancel();
                return completed == task;
            }
        }

        private static string Describe(Exception exception) => exception.GetType().FullName + ": " + exception.Message;

        private static TimeSpan Min(TimeSpan a, TimeSpan b) => a <= b ? a : b;

        private async Task ProduceAsync(Channel<OutboxMessage> channel, CancellationToken stopToken, CancellationToken processingToken)
        {
            ChannelWriter<OutboxMessage> writer = channel.Writer;
            TimeSpan interval = _options.PollIntervalMin;
            DateTime nextReclaimUtc = DateTime.MinValue;

            try
            {
                while (!stopToken.IsCancellationRequested)
                {
                    int claimed = 0;
                    int requested = 0;
                    try
                    {
                        DateTime now = _timeProvider.UtcNow;
                        if (now >= nextReclaimUtc)
                        {
                            await _store.ReclaimExpiredLeasesAsync(stopToken).ConfigureAwait(false);
                            nextReclaimUtc = now + _options.LeaseDuration;
                        }

                        // Wait for buffer space before claiming so that claimed leases do not age in a full channel.
                        if (!await writer.WaitToWriteAsync(stopToken).ConfigureAwait(false))
                        {
                            break;
                        }

                        int free = _options.ChannelCapacity - (channel.Reader.CanCount ? channel.Reader.Count : 0);
                        int workerBudget = Math.Max(1, _options.MaxDegreeOfParallelism * 2 - Volatile.Read(ref _inFlight));
                        requested = Math.Max(1, Math.Min(_options.BatchSize, Math.Min(free, workerBudget)));

                        IReadOnlyList<OutboxMessage> batch = await _store
                            .ClaimBatchAsync(_options.WorkerId, requested, _options.LeaseDuration, stopToken)
                            .ConfigureAwait(false);
                        claimed = batch.Count;
                        RecordPoll(claimed);

                        // Claimed messages are handed over even while stopping, so they are drained instead of
                        // waiting for lease expiry; only a forced stop aborts the hand-over.
                        foreach (OutboxMessage message in batch)
                        {
                            await writer.WriteAsync(message, processingToken).ConfigureAwait(false);
                        }

                        Volatile.Write(ref _consecutivePollFailures, 0);
                    }
                    catch (OperationCanceledException) when (stopToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        Interlocked.Increment(ref _consecutivePollFailures);
                        ReportError("poll", ex, null);
                        claimed = 0;
                    }

                    if (claimed > 0 && claimed >= requested)
                    {
                        // A full batch suggests more work is waiting: poll again immediately.
                        interval = _options.PollIntervalMin;
                        Interlocked.Exchange(ref _currentPollIntervalTicks, interval.Ticks);
                        continue;
                    }

                    interval = claimed > 0
                        ? _options.PollIntervalMin
                        : Min(TimeSpan.FromTicks(interval.Ticks * 2), _options.PollIntervalMax);
                    Interlocked.Exchange(ref _currentPollIntervalTicks, interval.Ticks);

                    try
                    {
                        if (await _signal.WaitAsync(interval, stopToken).ConfigureAwait(false))
                        {
                            interval = _options.PollIntervalMin;
                            Interlocked.Exchange(ref _currentPollIntervalTicks, interval.Ticks);
                        }
                    }
                    catch (OperationCanceledException) when (stopToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (ObjectDisposedException ex)
                    {
                        ReportError("poll", ex, null);
                        lock (_lifecycleGate)
                        {
                            if (_run is not null && ReferenceEquals(_run.Channel, channel))
                            {
                                _run.Stopping = true;
                            }
                        }

                        break;
                    }
                }
            }
            finally
            {
                writer.TryComplete();
            }
        }

        private async Task ConsumeAsync(
            ChannelReader<OutboxMessage> reader,
            BatchLeaseCoordinator? coordinator,
            CancellationToken processingToken)
        {
            try
            {
                while (await reader.WaitToReadAsync(processingToken).ConfigureAwait(false))
                {
                    while (!processingToken.IsCancellationRequested && reader.TryRead(out OutboxMessage? message))
                    {
                        await ProcessMessageAsync(message, coordinator, processingToken).ConfigureAwait(false);
                    }
                }
            }
            catch (OperationCanceledException) when (processingToken.IsCancellationRequested)
            {
                // Forced shutdown: buffered messages stay leased and are reclaimed after expiry.
            }
        }

        private async Task ProcessWithGateAsync(
            SemaphoreSlim gate,
            OutboxMessage message,
            BatchLeaseCoordinator? coordinator,
            CancellationToken cancellationToken)
        {
            await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await ProcessMessageAsync(message, coordinator, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                gate.Release();
            }
        }

        private BatchLeaseCoordinator? CreateLeaseCoordinator() =>
            _options.UseBatchLeaseRenewal && _store is IBatchLeaseStore batchStore
                ? new BatchLeaseCoordinator(batchStore, _options.WorkerId, _options.LeaseDuration, _options.LeaseRenewalInterval)
                : null;

        private ILeaseHandle CreateLeaseHandle(OutboxMessage message, BatchLeaseCoordinator? coordinator, CancellationToken cancellationToken)
        {
            if (coordinator is not null
                && coordinator.TryRegister(message.Id, cancellationToken, out BatchLeaseRegistration? registration))
            {
                return registration!;
            }

            // No batch-capable store, or the same message is already being renewed: fall back to a dedicated renewer.
            return new LeaseRenewer(
                _store,
                message.Id,
                _options.WorkerId,
                _options.LeaseDuration,
                _options.LeaseRenewalInterval,
                cancellationToken);
        }

        private async Task ProcessMessageAsync(OutboxMessage message, BatchLeaseCoordinator? coordinator, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _inFlight);
            IDisposable? activity = OutboxDiagnostics.StartProcessActivity(message);
            Stopwatch stopwatch = Stopwatch.StartNew();
            string outcome = OutboxDiagnostics.OutcomeError;
            string? error = null;

            try
            {
                ProcessOutcome result = await ProcessCoreAsync(message, coordinator, cancellationToken).ConfigureAwait(false);
                outcome = result.Outcome;
                error = result.Error;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                outcome = OutboxDiagnostics.OutcomeCancelled;
            }
            catch (Exception ex)
            {
                error = Describe(ex);
                ReportError("process", ex, message);
            }
            finally
            {
                stopwatch.Stop();
                OutboxDiagnostics.RecordProcessed(message.Topic, outcome, stopwatch.Elapsed.TotalMilliseconds);
                OutboxDiagnostics.CompleteProcessActivity(activity, outcome, error);
                Interlocked.Decrement(ref _inFlight);
            }
        }

        private async Task<ProcessOutcome> ProcessCoreAsync(
            OutboxMessage message,
            BatchLeaseCoordinator? coordinator,
            CancellationToken cancellationToken)
        {
            int maxAttempts = message.MaxAttempts > 0 ? message.MaxAttempts : _options.RetryBackoff.MaxAttempts;

            // Attempts are counted on claim, so a message that repeatedly crashed its worker exceeds the limit here.
            if (message.AttemptCount > maxAttempts)
            {
                return await DeadLetterAsync(
                    message,
                    "Maximum attempts (" + maxAttempts + ") exceeded.",
                    cancellationToken).ConfigureAwait(false);
            }

            // The message may have waited in the buffer; refresh the lease before starting work if it is close to expiry.
            if (message.LockedUntilUtc.HasValue
                && message.LockedUntilUtc.Value - _timeProvider.UtcNow <= _options.LeaseRenewalInterval)
            {
                bool extended = await _store
                    .ExtendLeaseAsync(message.Id, _options.WorkerId, _options.LeaseDuration, cancellationToken)
                    .ConfigureAwait(false);
                if (!extended)
                {
                    return LeaseLost();
                }
            }

            IOutboxHandler? handler = _registry.Resolve(message.Topic);
            if (handler is null)
            {
                string reason = "No handler registered for topic '" + message.Topic + "'.";
                return _options.DeadLetterOnMissingHandler
                    ? await DeadLetterAsync(message, reason, cancellationToken).ConfigureAwait(false)
                    : await RetryAsync(message, maxAttempts, null, reason, cancellationToken).ConfigureAwait(false);
            }

            OutboxHandleResult result;
            ILeaseHandle renewer = CreateLeaseHandle(message, coordinator, cancellationToken);
            try
            {
                try
                {
                    result = await BuildPipeline(handler)(message, renewer.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (renewer.LeaseLost)
                {
                    return LeaseLost();
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    result = OutboxHandleResult.Retry(null, Describe(ex));
                }
            }
            finally
            {
                await renewer.DisposeAsync().ConfigureAwait(false);
            }

            if (renewer.LeaseLost)
            {
                return LeaseLost();
            }

            switch (result.Outcome)
            {
                case OutboxHandleOutcome.Ack:
                    if (!await _store.MarkSucceededAsync(message.Id, _options.WorkerId, cancellationToken).ConfigureAwait(false))
                    {
                        return LeaseLost();
                    }

                    Interlocked.Increment(ref _totalSucceeded);
                    return new ProcessOutcome(OutboxDiagnostics.OutcomeSucceeded, null);

                case OutboxHandleOutcome.DeadLetter:
                    return await DeadLetterAsync(
                        message,
                        result.Error ?? "Dead-lettered by handler.",
                        cancellationToken).ConfigureAwait(false);

                default:
                    return await RetryAsync(
                        message,
                        maxAttempts,
                        result.RetryDelay,
                        result.Error ?? "Retry requested by handler.",
                        cancellationToken).ConfigureAwait(false);
            }
        }

        private async Task<ProcessOutcome> RetryAsync(
            OutboxMessage message,
            int maxAttempts,
            TimeSpan? explicitDelay,
            string error,
            CancellationToken cancellationToken)
        {
            if (message.AttemptCount >= maxAttempts)
            {
                return await DeadLetterAsync(
                    message,
                    "Maximum attempts (" + maxAttempts + ") reached. Last error: " + error,
                    cancellationToken).ConfigureAwait(false);
            }

            TimeSpan delay = explicitDelay ?? _backoff.Compute(message.AttemptCount);
            bool updated = await _store
                .MarkFailedAsync(message.Id, _options.WorkerId, delay, error, cancellationToken)
                .ConfigureAwait(false);
            if (!updated)
            {
                return LeaseLost();
            }

            Interlocked.Increment(ref _totalRetried);
            return new ProcessOutcome(OutboxDiagnostics.OutcomeRetried, error);
        }

        private async Task<ProcessOutcome> DeadLetterAsync(OutboxMessage message, string reason, CancellationToken cancellationToken)
        {
            bool moved = await _store
                .MoveToDeadLetterAsync(message.Id, _options.WorkerId, reason, cancellationToken)
                .ConfigureAwait(false);
            if (!moved)
            {
                return LeaseLost();
            }

            Interlocked.Increment(ref _totalDeadLettered);
            return new ProcessOutcome(OutboxDiagnostics.OutcomeDeadLettered, reason);
        }

        private ProcessOutcome LeaseLost()
        {
            Interlocked.Increment(ref _totalLeasesLost);
            return new ProcessOutcome(OutboxDiagnostics.OutcomeLeaseLost, "Lease lost.");
        }

        private OutboxHandlerDelegate BuildPipeline(IOutboxHandler handler)
        {
            OutboxHandlerDelegate pipeline = handler.HandleAsync;
            for (int i = _middlewares.Length - 1; i >= 0; i--)
            {
                IOutboxMiddleware middleware = _middlewares[i];
                OutboxHandlerDelegate next = pipeline;
                pipeline = (message, cancellationToken) => middleware.InvokeAsync(message, next, cancellationToken);
            }

            return pipeline;
        }

        private void RecordPoll(int claimed)
        {
            Interlocked.Exchange(ref _lastPollTicks, _timeProvider.UtcNow.Ticks);
            Volatile.Write(ref _lastClaimCount, claimed);
            if (claimed > 0)
            {
                Interlocked.Add(ref _totalClaimed, claimed);
                OutboxDiagnostics.RecordClaimed(claimed);
            }
        }

        private void ReportError(string stage, Exception exception, OutboxMessage? message)
        {
            Interlocked.Increment(ref _totalErrors);
            Volatile.Write(ref _lastError, Describe(exception));
            Interlocked.Exchange(ref _lastErrorTicks, _timeProvider.UtcNow.Ticks);

            EventHandler<OutboxRelayErrorEventArgs>? handler = Error;
            if (handler is null)
            {
                return;
            }

            try
            {
                handler(this, new OutboxRelayErrorEventArgs(stage, exception, message));
            }
            catch (Exception)
            {
                // Subscriber failures must never break the relay loops.
            }
        }

        private void ThrowIfDisposed()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(OutboxRelayEngine));
            }
        }

        private readonly struct ProcessOutcome
        {
            public ProcessOutcome(string outcome, string? error)
            {
                Outcome = outcome;
                Error = error;
            }

            public string Outcome { get; }

            public string? Error { get; }
        }

        private sealed class RunState : IDisposable
        {
            public RunState(Channel<OutboxMessage> channel)
            {
                Channel = channel;
            }

            public Channel<OutboxMessage> Channel { get; }

            public CancellationTokenSource StopCts { get; } = new CancellationTokenSource();

            public CancellationTokenSource ProcessingCts { get; } = new CancellationTokenSource();

            public BatchLeaseCoordinator? LeaseCoordinator { get; set; }

            public Task Producer { get; set; } = Task.CompletedTask;

            public Task[] Consumers { get; set; } = Array.Empty<Task>();

            public bool Stopping { get; set; }

            public Task? StopTask { get; set; }

            public void Dispose()
            {
                StopCts.Dispose();
                ProcessingCts.Dispose();
            }
        }
    }
}
