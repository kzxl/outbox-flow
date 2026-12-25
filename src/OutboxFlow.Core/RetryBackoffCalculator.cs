using System;
#if !NET8_0_OR_GREATER
using System.Threading;
#endif
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Computes retry delays using exponential backoff with jitter or decorrelated jitter, capped at
    /// <see cref="RetryBackoffOptions.MaxDelay"/>. Instances are thread-safe.
    /// </summary>
    public sealed class RetryBackoffCalculator
    {
#if !NET8_0_OR_GREATER
        [ThreadStatic]
        private static Random? t_random;

        private static int s_seed = Environment.TickCount;
#endif

        private readonly RetryBackoffOptions _options;
        private readonly Random? _random;
        private readonly object _randomLock = new object();

        /// <summary>Initializes a new instance.</summary>
        /// <param name="options">Backoff policy.</param>
        /// <param name="random">
        /// Optional random source for deterministic tests. Access is serialized internally.
        /// When omitted, a thread-safe shared generator is used.
        /// </param>
        public RetryBackoffCalculator(RetryBackoffOptions options, Random? random = null)
        {
            _options = Guard.NotNull(options, nameof(options));
            _options.Validate();
            _random = random;
        }

        /// <summary>Computes the delay to apply after the given number of attempts.</summary>
        /// <param name="attempt">Number of attempts performed so far (1 for the first failure). Values below 1 are treated as 1.</param>
        /// <returns>A delay within [0, MaxDelay].</returns>
        public TimeSpan Compute(int attempt)
        {
            if (attempt < 1)
            {
                attempt = 1;
            }

            double baseMs = _options.BaseDelay.TotalMilliseconds;
            double maxMs = _options.MaxDelay.TotalMilliseconds;
            if (maxMs <= 0)
            {
                return TimeSpan.Zero;
            }

            double delayMs;
            if (_options.UseDecorrelatedJitter)
            {
                // Decorrelated jitter: delay ~ U[base, 3 * previous], where "previous" is the exponential delay
                // of the preceding attempt. This keeps the calculation stateless per message.
                double previous = attempt == 1 ? baseMs : Exponential(attempt - 1, baseMs, maxMs);
                double upper = Math.Min(maxMs, Math.Max(baseMs, previous * 3));
                delayMs = baseMs + (NextDouble() * (upper - baseMs));
            }
            else
            {
                double exponential = Exponential(attempt, baseMs, maxMs);
                double jitter = exponential * _options.JitterFactor * ((NextDouble() * 2) - 1);
                delayMs = exponential + jitter;
            }

            if (double.IsNaN(delayMs) || delayMs < 0)
            {
                delayMs = 0;
            }

            if (delayMs > maxMs)
            {
                delayMs = maxMs;
            }

            return TimeSpan.FromMilliseconds(delayMs);
        }

        private static double Exponential(int attempt, double baseMs, double maxMs)
        {
            int exponent = Math.Min(attempt - 1, 62);
            double value = baseMs * Math.Pow(2, exponent);
            return double.IsInfinity(value) || value > maxMs ? maxMs : value;
        }

        private double NextDouble()
        {
            if (_random is not null)
            {
                lock (_randomLock)
                {
                    return _random.NextDouble();
                }
            }

#if NET8_0_OR_GREATER
            return Random.Shared.NextDouble();
#else
            Random? random = t_random;
            if (random is null)
            {
                random = new Random(Interlocked.Increment(ref s_seed));
                t_random = random;
            }

            return random.NextDouble();
#endif
        }
    }
}
