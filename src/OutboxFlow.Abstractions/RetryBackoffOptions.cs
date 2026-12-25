using System;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Retry delay policy applied when a handler requests a retry without an explicit delay or throws.
    /// </summary>
    public sealed class RetryBackoffOptions
    {
        /// <summary>Delay after the first failed attempt. Default: 1 second.</summary>
        public TimeSpan BaseDelay { get; set; } = TimeSpan.FromSeconds(1);

        /// <summary>Upper bound for any computed delay. Default: 5 minutes.</summary>
        public TimeSpan MaxDelay { get; set; } = TimeSpan.FromMinutes(5);

        /// <summary>
        /// Relative jitter in the range [0, 1] applied to exponential delays (for example, 0.2 = ±20%).
        /// Ignored when <see cref="UseDecorrelatedJitter"/> is enabled. Default: 0.2.
        /// </summary>
        public double JitterFactor { get; set; } = 0.2;

        /// <summary>
        /// Attempt limit used by the relay when a message does not define <see cref="OutboxMessage.MaxAttempts"/>. Default: 10.
        /// </summary>
        public int MaxAttempts { get; set; } = 10;

        /// <summary>
        /// When <see langword="true"/>, uses decorrelated jitter (delay drawn from [BaseDelay, 3 × previous delay]);
        /// otherwise uses exponential backoff with symmetric jitter. Default: <see langword="true"/>.
        /// </summary>
        public bool UseDecorrelatedJitter { get; set; } = true;

        /// <summary>Validates the option values.</summary>
        /// <exception cref="ArgumentOutOfRangeException">A value is outside its permitted range.</exception>
        public void Validate()
        {
            if (BaseDelay < TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(BaseDelay), "BaseDelay must not be negative.");
            }

            if (MaxDelay < BaseDelay)
            {
                throw new ArgumentOutOfRangeException(nameof(MaxDelay), "MaxDelay must be greater than or equal to BaseDelay.");
            }

            if (double.IsNaN(JitterFactor) || JitterFactor < 0 || JitterFactor > 1)
            {
                throw new ArgumentOutOfRangeException(nameof(JitterFactor), "JitterFactor must be within [0, 1].");
            }

            if (MaxAttempts < 1)
            {
                throw new ArgumentOutOfRangeException(nameof(MaxAttempts), "MaxAttempts must be at least 1.");
            }
        }
    }
}
