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
    /// On start the service optionally ensures the store schemas and starts the relay. On stop it drains buffered and
    /// in-flight messages through <see cref="OutboxRelayEngine.StopAsync"/>, bounded by
    /// <see cref="OutboxOptions.ShutdownDrainTimeout"/> and the host shutdown token.
    /// </remarks>
    public sealed class OutboxBackgroundService : BackgroundService
    {
        private readonly OutboxRelayEngine _engine;
        private readonly IOutboxStore _store;
        private readonly IInboxStore? _inboxStore;
        private readonly OutboxFlowHostingOptions _hostingOptions;
        private readonly ILogger _logger;
        private int _disposed;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="engine">Relay engine.</param>
        /// <param name="store">Outbox store.</param>
        /// <param name="hostingOptions">Host-level options.</param>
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
            _logger = (ILogger?)logger ?? NullLogger.Instance;
            _inboxStore = inboxStore;
            _engine.Error += OnRelayError;
        }

        /// <summary>Gets the hosted relay engine.</summary>
        public OutboxRelayEngine Engine => _engine;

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

                await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Host shutdown; draining happens in StopAsync.
            }
        }

        private void OnRelayError(object? sender, OutboxRelayErrorEventArgs e) =>
            _logger.LogError(e.Exception, "Outbox relay error during {Stage}.", e.Stage);
    }
}
