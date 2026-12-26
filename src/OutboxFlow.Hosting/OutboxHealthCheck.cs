using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;

namespace OutboxFlow.Hosting
{
    /// <summary>
    /// Reports relay health from <see cref="OutboxRelayEngine.GetHealthSnapshot"/>.
    /// </summary>
    /// <remarks>
    /// <list type="bullet">
    /// <item><description>Unhealthy: the relay is not running, or consecutive poll failures reached
    /// <see cref="OutboxHealthCheckOptions.UnhealthyPollFailureThreshold"/>.</description></item>
    /// <item><description>Degraded: consecutive poll failures reached
    /// <see cref="OutboxHealthCheckOptions.DegradedPollFailureThreshold"/>.</description></item>
    /// <item><description>Degraded: <see cref="OutboxHealthCheckOptions.MaxPendingLag"/> or
    /// <see cref="OutboxHealthCheckOptions.MaxDeadLetterCount"/> is exceeded (or queue metrics cannot be read), when the
    /// relay's store implements <see cref="IOutboxMetricsStore"/>.</description></item>
    /// <item><description>Healthy: otherwise.</description></item>
    /// </list>
    /// Register it with <c>services.AddHealthChecks().AddCheck&lt;OutboxHealthCheck&gt;("outbox")</c>.
    /// </remarks>
    public sealed class OutboxHealthCheck : IHealthCheck
    {
        private readonly OutboxRelayEngine _engine;
        private readonly OutboxHealthCheckOptions _options;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="engine">Relay engine to inspect.</param>
        /// <param name="options">Optional thresholds; defaults are used when omitted.</param>
        public OutboxHealthCheck(OutboxRelayEngine engine, OutboxHealthCheckOptions? options = null)
        {
            _engine = engine ?? throw new ArgumentNullException(nameof(engine));
            _options = options ?? new OutboxHealthCheckOptions();
        }

        /// <inheritdoc />
        public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            OutboxHealthSnapshot snapshot = _engine.GetHealthSnapshot();
            Dictionary<string, object> data = BuildData(snapshot);

            if (!snapshot.IsRunning)
            {
                return HealthCheckResult.Unhealthy("Outbox relay is not running.", data: data);
            }

            int failures = snapshot.ConsecutivePollFailures;
            if (failures >= Math.Max(1, _options.UnhealthyPollFailureThreshold))
            {
                return HealthCheckResult.Unhealthy(
                    "Outbox relay failed to poll the store " + failures + " consecutive times. Last error: " + snapshot.LastError,
                    data: data);
            }

            if (failures >= Math.Max(1, _options.DegradedPollFailureThreshold))
            {
                return HealthCheckResult.Degraded(
                    "Outbox relay failed to poll the store " + failures + " consecutive times. Last error: " + snapshot.LastError,
                    data: data);
            }

            string? queueProblem = await CheckQueueAsync(data, cancellationToken).ConfigureAwait(false);
            if (queueProblem is not null)
            {
                return HealthCheckResult.Degraded(queueProblem, data: data);
            }

            return HealthCheckResult.Healthy("Outbox relay is running.", data);
        }

        private async Task<string?> CheckQueueAsync(Dictionary<string, object> data, CancellationToken cancellationToken)
        {
            if (!_options.MaxPendingLag.HasValue && !_options.MaxDeadLetterCount.HasValue)
            {
                return null;
            }

            if (_engine.Store is not IOutboxMetricsStore metricsStore)
            {
                return null;
            }

            OutboxQueueMetrics metrics;
            try
            {
                metrics = await metricsStore.GetQueueMetricsAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                return "Outbox queue metrics are unavailable: " + ex.GetType().FullName + ": " + ex.Message;
            }

            data["pendingCount"] = metrics.PendingCount;
            data["retryScheduledCount"] = metrics.RetryScheduledCount;
            data["deadLetterCount"] = metrics.DeadLetterCount;
            TimeSpan lag = TimeSpan.Zero;
            if (metrics.OldestPendingUtc.HasValue)
            {
                data["oldestPendingUtc"] = metrics.OldestPendingUtc.Value;
                TimeSpan waited = _engine.TimeProvider.UtcNow - metrics.OldestPendingUtc.Value;
                lag = waited > TimeSpan.Zero ? waited : TimeSpan.Zero;
            }

            data["pendingLagMs"] = lag.TotalMilliseconds;

            if (_options.MaxPendingLag.HasValue && lag > _options.MaxPendingLag.Value)
            {
                return "Oldest eligible outbox message has waited " + lag + ", exceeding the limit of " + _options.MaxPendingLag.Value + ".";
            }

            if (_options.MaxDeadLetterCount.HasValue && metrics.DeadLetterCount > _options.MaxDeadLetterCount.Value)
            {
                return "Outbox holds " + metrics.DeadLetterCount + " dead-lettered messages, exceeding the limit of "
                    + _options.MaxDeadLetterCount.Value + ".";
            }

            return null;
        }

        private static Dictionary<string, object> BuildData(OutboxHealthSnapshot snapshot)
        {
            Dictionary<string, object> data = new Dictionary<string, object>(StringComparer.Ordinal)
            {
                ["workerId"] = snapshot.WorkerId,
                ["isRunning"] = snapshot.IsRunning,
                ["inFlight"] = snapshot.InFlight,
                ["channelDepth"] = snapshot.ChannelDepth,
                ["totalClaimed"] = snapshot.TotalClaimed,
                ["totalSucceeded"] = snapshot.TotalSucceeded,
                ["totalRetried"] = snapshot.TotalRetried,
                ["totalDeadLettered"] = snapshot.TotalDeadLettered,
                ["totalLeasesLost"] = snapshot.TotalLeasesLost,
                ["totalErrors"] = snapshot.TotalErrors,
                ["consecutivePollFailures"] = snapshot.ConsecutivePollFailures,
                ["currentPollIntervalMs"] = snapshot.CurrentPollInterval.TotalMilliseconds,
            };

            if (snapshot.LastPollUtc.HasValue)
            {
                data["lastPollUtc"] = snapshot.LastPollUtc.Value;
            }

            if (snapshot.LastError is not null)
            {
                data["lastError"] = snapshot.LastError;
            }

            return data;
        }
    }
}
