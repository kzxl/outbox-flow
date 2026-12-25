using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Diagnostics.HealthChecks;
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
        public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            OutboxHealthSnapshot snapshot = _engine.GetHealthSnapshot();
            IReadOnlyDictionary<string, object> data = BuildData(snapshot);

            if (!snapshot.IsRunning)
            {
                return Task.FromResult(HealthCheckResult.Unhealthy("Outbox relay is not running.", data: data));
            }

            int failures = snapshot.ConsecutivePollFailures;
            if (failures >= Math.Max(1, _options.UnhealthyPollFailureThreshold))
            {
                return Task.FromResult(HealthCheckResult.Unhealthy(
                    "Outbox relay failed to poll the store " + failures + " consecutive times. Last error: " + snapshot.LastError,
                    data: data));
            }

            if (failures >= Math.Max(1, _options.DegradedPollFailureThreshold))
            {
                return Task.FromResult(HealthCheckResult.Degraded(
                    "Outbox relay failed to poll the store " + failures + " consecutive times. Last error: " + snapshot.LastError,
                    data: data));
            }

            return Task.FromResult(HealthCheckResult.Healthy("Outbox relay is running.", data));
        }

        private static IReadOnlyDictionary<string, object> BuildData(OutboxHealthSnapshot snapshot)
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
