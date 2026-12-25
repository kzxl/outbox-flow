using System;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Argument validation helpers shared by the core components.
    /// </summary>
    internal static class Guard
    {
        public static T NotNull<T>(T? value, string parameterName)
            where T : class
        {
#if NET8_0_OR_GREATER
            ArgumentNullException.ThrowIfNull(value, parameterName);
            return value;
#else
            if (value is null)
            {
                throw new ArgumentNullException(parameterName);
            }

            return value;
#endif
        }

        public static string NotNullOrWhiteSpace(string? value, string parameterName)
        {
            if (value is null)
            {
                throw new ArgumentNullException(parameterName);
            }

            if (value.Trim().Length == 0)
            {
                throw new ArgumentException("Value must not be empty or whitespace.", parameterName);
            }

            return value;
        }

        public static TimeSpan Positive(TimeSpan value, string parameterName)
        {
            if (value <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(parameterName, value, "Value must be greater than zero.");
            }

            return value;
        }

        public static int Positive(int value, string parameterName)
        {
            if (value <= 0)
            {
                throw new ArgumentOutOfRangeException(parameterName, value, "Value must be greater than zero.");
            }

            return value;
        }
    }
}
