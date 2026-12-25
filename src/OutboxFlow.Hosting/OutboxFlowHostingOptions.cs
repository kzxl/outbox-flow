namespace OutboxFlow.Hosting
{
    /// <summary>
    /// Host-level behavior of the OutboxFlow background service.
    /// </summary>
    public sealed class OutboxFlowHostingOptions
    {
        /// <summary>
        /// When <see langword="true"/>, the background service calls <c>EnsureSchemaAsync</c> on the outbox store (and on
        /// the inbox store, when registered) before starting the relay. Default: <see langword="false"/>.
        /// </summary>
        public bool EnsureSchemaOnStartup { get; set; }
    }

    /// <summary>
    /// Thresholds used by <see cref="OutboxHealthCheck"/>.
    /// </summary>
    public sealed class OutboxHealthCheckOptions
    {
        /// <summary>Consecutive poll failures at which the relay is reported as degraded. Default: 1.</summary>
        public int DegradedPollFailureThreshold { get; set; } = 1;

        /// <summary>Consecutive poll failures at which the relay is reported as unhealthy. Default: 5.</summary>
        public int UnhealthyPollFailureThreshold { get; set; } = 5;
    }
}
