using System;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Abstraction over the wall clock so that time-dependent behavior can be tested with a deterministic fake clock.
    /// </summary>
    public interface ITimeProvider
    {
        /// <summary>Gets the current UTC time.</summary>
        DateTime UtcNow { get; }
    }

    /// <summary>
    /// <see cref="ITimeProvider"/> backed by <see cref="DateTime.UtcNow"/>.
    /// </summary>
    public sealed class SystemTimeProvider : ITimeProvider
    {
        /// <summary>Shared instance.</summary>
        public static SystemTimeProvider Instance { get; } = new SystemTimeProvider();

        /// <inheritdoc />
        public DateTime UtcNow => DateTime.UtcNow;
    }
}
