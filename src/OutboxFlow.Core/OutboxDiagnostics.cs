using System;
#if NET8_0_OR_GREATER
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
#endif
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Tracing and metrics instrumentation for the relay. On targets without
    /// <c>System.Diagnostics.Metrics</c> and <c>ActivitySource</c> support, all recording methods are no-ops.
    /// </summary>
    public static class OutboxDiagnostics
    {
        /// <summary>Name of the <c>ActivitySource</c> used for tracing.</summary>
        public const string ActivitySourceName = "OutboxFlow";

        /// <summary>Name of the <c>Meter</c> used for metrics.</summary>
        public const string MeterName = "OutboxFlow";

        internal const string OutcomeSucceeded = "succeeded";
        internal const string OutcomeRetried = "retried";
        internal const string OutcomeDeadLettered = "dead_lettered";
        internal const string OutcomeLeaseLost = "lease_lost";
        internal const string OutcomeCancelled = "cancelled";
        internal const string OutcomeError = "error";

#if NET8_0_OR_GREATER
        private static readonly string? AssemblyVersion = typeof(OutboxDiagnostics).Assembly.GetName().Version?.ToString();

        /// <summary>Activity source emitting one consumer span per processing attempt.</summary>
        public static ActivitySource ActivitySource { get; } = new ActivitySource(ActivitySourceName, AssemblyVersion);

        /// <summary>Meter exposing relay counters and histograms.</summary>
        public static Meter Meter { get; } = new Meter(MeterName, AssemblyVersion);

        private static readonly Counter<long> ClaimedCounter =
            Meter.CreateCounter<long>("outboxflow.messages.claimed", "{message}", "Messages claimed from the store.");

        private static readonly Counter<long> ProcessedCounter =
            Meter.CreateCounter<long>("outboxflow.messages.processed", "{message}", "Processing attempts by outcome.");

        private static readonly Histogram<double> DurationHistogram =
            Meter.CreateHistogram<double>("outboxflow.process.duration", "ms", "Duration of a processing attempt.");
#endif

        internal static IDisposable? StartProcessActivity(OutboxMessage message)
        {
#if NET8_0_OR_GREATER
            // A valid W3C trace context captured at publish time becomes the parent; otherwise the ambient activity is used.
            Activity? activity = OutboxTraceContext.TryExtractParent(message.HeadersJson, out ActivityContext parent)
                ? ActivitySource.StartActivity("outboxflow.process", ActivityKind.Consumer, parent)
                : ActivitySource.StartActivity("outboxflow.process", ActivityKind.Consumer);
            if (activity is not null)
            {
                activity.SetTag("messaging.system", "outboxflow");
                activity.SetTag("messaging.destination.name", message.Topic);
                activity.SetTag("messaging.message.id", message.MessageId.ToString());
                activity.SetTag("outboxflow.message.attempt", message.AttemptCount);
                if (message.CorrelationId is not null)
                {
                    activity.SetTag("messaging.message.conversation_id", message.CorrelationId);
                }

                if (message.TenantId is not null)
                {
                    activity.SetTag("outboxflow.tenant.id", message.TenantId);
                }
            }

            return activity;
#else
            _ = message;
            return null;
#endif
        }

        internal static void CompleteProcessActivity(IDisposable? activityScope, string outcome, string? error)
        {
#if NET8_0_OR_GREATER
            if (activityScope is Activity activity)
            {
                activity.SetTag("outboxflow.outcome", outcome);
                if (error is not null)
                {
                    activity.SetStatus(ActivityStatusCode.Error, error);
                }
            }
#else
            _ = outcome;
            _ = error;
#endif
            activityScope?.Dispose();
        }

        internal static void RecordClaimed(int count)
        {
#if NET8_0_OR_GREATER
            if (count > 0)
            {
                ClaimedCounter.Add(count);
            }
#else
            _ = count;
#endif
        }

        internal static void RecordProcessed(string topic, string outcome, double elapsedMilliseconds)
        {
#if NET8_0_OR_GREATER
            KeyValuePair<string, object?> topicTag = new KeyValuePair<string, object?>("messaging.destination.name", topic);
            KeyValuePair<string, object?> outcomeTag = new KeyValuePair<string, object?>("outboxflow.outcome", outcome);
            ProcessedCounter.Add(1, topicTag, outcomeTag);
            DurationHistogram.Record(elapsedMilliseconds, topicTag, outcomeTag);
#else
            _ = topic;
            _ = outcome;
            _ = elapsedMilliseconds;
#endif
        }
    }
}
