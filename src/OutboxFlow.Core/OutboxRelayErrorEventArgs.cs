using System;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Describes an unexpected error observed by the relay. Handler failures that are converted to retries are not
    /// reported here; only store and infrastructure failures are.
    /// </summary>
    public sealed class OutboxRelayErrorEventArgs : EventArgs
    {
        /// <summary>Initializes a new instance.</summary>
        /// <param name="stage">Relay stage in which the error occurred (for example, "poll" or "process").</param>
        /// <param name="exception">The exception.</param>
        /// <param name="message">The message being processed, if any.</param>
        public OutboxRelayErrorEventArgs(string stage, Exception exception, OutboxMessage? message)
        {
            Stage = stage;
            Exception = exception;
            Message = message;
        }

        /// <summary>Relay stage in which the error occurred.</summary>
        public string Stage { get; }

        /// <summary>The exception.</summary>
        public Exception Exception { get; }

        /// <summary>The message being processed, if any.</summary>
        public OutboxMessage? Message { get; }
    }
}
