using System;
using System.Threading;
using OutboxFlow.Core;

namespace OutboxFlow.UnitTests.Infrastructure
{
    /// <summary>Deterministic, manually advanced clock.</summary>
    public sealed class FakeTimeProvider : ITimeProvider
    {
        public static readonly DateTime DefaultStart = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);

        private long _ticks;

        public FakeTimeProvider(DateTime? start = null)
        {
            _ticks = (start ?? DefaultStart).Ticks;
        }

        public DateTime UtcNow => new DateTime(Interlocked.Read(ref _ticks), DateTimeKind.Utc);

        public void Advance(TimeSpan delta) => Interlocked.Add(ref _ticks, delta.Ticks);

        public void Set(DateTime utc) => Interlocked.Exchange(ref _ticks, utc.Ticks);
    }
}
