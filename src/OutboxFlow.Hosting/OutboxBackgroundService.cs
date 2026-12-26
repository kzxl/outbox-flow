using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;

namespace OutboxFlow.Hosting
{
    /// <summary>
    /// Hosts an <see cref="OutboxRelayEngine"/> for the lifetime of the application.
    /// </summary>
    /// <remarks>
    /// On start the service optionally ensures the store schemas and starts the relay. When
    /// <see cref="OutboxFlowHostingOptions.AutoPruneEnabled"/> is set it also runs <see cref="RunMaintenanceOnceAsync"/>
    /// every <see cref="OutboxFlowHostingOptions.AutoPruneInterval"/>. On stop it drains buffered and in-flight messages
    /// through <see cref="OutboxRelayEngine.StopAsync"/>, bounded by <see cref="OutboxOptions.ShutdownDrainTimeout"/> and the
    /// host shutdown token.
    /// </remarks>
    public sealed class OutboxBackgroundService : BackgroundService
    {
        private readonly OutboxRelayEngine _engine;
        private readonly IOutboxStore _store;
        private readonly IInboxStore? _inboxStore;
        private readonly OutboxFlowHostingOptions _hostingOptions;
        private readonly ITimeProvider _timeProvider;
        private readonly ILogger _logger;
        private int _disposed;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="engine">Relay engine.</param>
        /// <param name="store">Outbox store.</param>
        /// <param name="hostingOptions">Host-level options; automatic prune settings are validated when enabled.</param>
        /// <param name="logger">Optional logger.</param>
        /// <param name="inboxStore">Optional inbox store.</param>
        public OutboxBackgroundService(
            OutboxRelayEngine engine,
            IOutboxStore store,
            OutboxFlowHostingOptions hostingOptions,
            ILogger<OutboxBackgroundService>? logger = null,
            IInboxStore? inboxStore = null)
        {
            _engine = engine ?? throw new ArgumentNullException(nameof(engine));
            _store = store ?? throw new ArgumentNullException(nameof(store));
            _hostingOptions = hostingOptions ?? throw new ArgumentNullException(nameof(hostingOptions));
            if (_hostingOptions.AutoPruneEnabled)
            {
                _hostingOptions.Validate();
            }

            _logger = (ILogger?)logger ?? NullLogger.Instance;
            _inboxStore = inboxStore;
            _timeProvider = engine.TimeProvider;
            _engine.Error += OnRelayError;
        }

        /// <summary>Gets the hosted relay engine.</summary>
        public OutboxRelayEngine Engine => _engine;

        /// <summary>
        /// Runs one maintenance pass: prunes succeeded messages older than
        /// <see cref="OutboxFlowHostingOptions.SucceededRetention"/> (when the store implements
        /// <see cref="IOutboxMaintenanceStore"/>) and inbox records older than
        /// <see cref="OutboxFlowHostingOptions.InboxRetention"/> (when set and an inbox store is registered).
        /// </summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The number of removed messages and inbox records.</returns>
        public async Task<OutboxMaintenanceResult> RunMaintenanceOnceAsync(CancellationToken cancellationToken = default)
        {
            _hostingOptions.Validate();
            DateTime now = _timeProvider.UtcNow;
            int succeededPruned = 0;
            int inboxPruned = 0;

            if (_store is IOutboxMaintenanceStore maintenance)
            {
                succeededPruned = await maintenance
                    .PruneSucceededAsync(now - _hostingOptions.SucceededRetention, _hostingOptions.PruneBatchSize, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (_inboxStore is not null && _hostingOptions.InboxRetention.HasValue)
            {
                inboxPruned = await _inboxStore
                    .PruneAsync(now - _hostingOptions.InboxRetention.Value, cancellationToken)
                    .ConfigureAwait(false);
            }

            return new OutboxMaintenanceResult(succeededPruned, inboxPruned);
        }

        /// <inheritdoc />
        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            try
            {
                await base.StopAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                await _engine.StopAsync(cancellationToken).ConfigureAwait(false);
                _logger.LogInformation("Outbox relay {WorkerId} stopped.", _engine.Options.WorkerId);
            }
        }

        /// <inheritdoc />
        public override void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                _engine.Error -= OnRelayError;
            }

            base.Dispose();
        }

        /// <inheritdoc />
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            try
            {
                if (_hostingOptions.EnsureSchemaOnStartup)
                {
                    await _store.EnsureSchemaAsync(stoppingToken).ConfigureAwait(false);
                    if (_inboxStore is not null)
                    {
                        await _inboxStore.EnsureSchemaAsync(stoppingToken).ConfigureAwait(false);
                    }
                }

                await _engine.StartAsync(stoppingToken).ConfigureAwait(false);
                _logger.LogInformation("Outbox relay {WorkerId} started.", _engine.Options.WorkerId);

                if (_hostingOptions.AutoPruneEnabled)
                {
                    await RunAutoPruneLoopAsync(stoppingToken).ConfigureAwait(false);
                }
                else
                {
                    await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Host shutdown; draining happens in StopAsync.
            }
        }

        private async Task RunAutoPruneLoopAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    OutboxMaintenanceResult result = await RunMaintenanceOnceAsync(stoppingToken).ConfigureAwait(false);
                    if (result.SucceededPruned > 0 || result.InboxPruned > 0)
                    {
                        _logger.LogInformation(
                            "Outbox maintenance pruned {SucceededPruned} succeeded messages and {InboxPruned} inbox records.",
                            result.SucceededPruned,
                            result.InboxPruned);
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    // Maintenance failures never stop the relay; the next run retries.
                    _logger.LogError(ex, "Outbox maintenance failed.");
                }

                await Task.Delay(_hostingOptions.AutoPruneInterval, stoppingToken).ConfigureAwait(false);
            }
        }

        private void OnRelayError(object? sender, OutboxRelayErrorEventArgs e) =>
            _logger.LogError(e.Exception, "Outbox relay error during {Stage}.", e.Stage);
    }

    /// <summary>
    /// Outcome of <see cref="OutboxBackgroundService.RunMaintenanceOnceAsync"/>.
    /// </summary>
    public sealed class OutboxMaintenanceResult
    {
        /// <summary>Initializes a new instance.</summary>
        /// <param name="succeededPruned">Number of removed succeeded messages.</param>
        /// <param name="inboxPruned">Number of removed inbox records.</param>
        public OutboxMaintenanceResult(int succeededPruned, int inboxPruned)
        {
            SucceededPruned = succeededPruned;
            InboxPruned = inboxPruned;
        }

        /// <summary>Gets the number of removed succeeded messages.</summary>
        public int SucceededPruned { get; }

        /// <summary>Gets the number of removed inbox records.</summary>
        public int InboxPruned { get; }
    }
}
