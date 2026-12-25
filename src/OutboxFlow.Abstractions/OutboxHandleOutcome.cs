namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Outcome reported by a handler for a single processing attempt.
    /// </summary>
    public enum OutboxHandleOutcome
    {
        /// <summary>The message was processed successfully.</summary>
        Ack = 0,

        /// <summary>The attempt failed transiently; the message should be retried.</summary>
        Retry = 1,

        /// <summary>The message cannot be processed; move it to the dead-letter queue.</summary>
        DeadLetter = 2,
    }
}
