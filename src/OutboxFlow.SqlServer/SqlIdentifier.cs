using System;

namespace OutboxFlow.SqlServer
{
    /// <summary>
    /// Validation and quoting of SQL Server identifiers supplied through configuration.
    /// </summary>
    internal static class SqlIdentifier
    {
        private const int MaxLength = 128;

        public static void Validate(string? value, string parameterName, bool allowEmpty)
        {
            if (value is null)
            {
                throw new ArgumentNullException(parameterName);
            }

            if (value.Length == 0)
            {
                if (allowEmpty)
                {
                    return;
                }

                throw new ArgumentException("Identifier must not be empty.", parameterName);
            }

            if (value.Length > MaxLength)
            {
                throw new ArgumentException("Identifier must not exceed " + MaxLength + " characters.", parameterName);
            }

            for (int i = 0; i < value.Length; i++)
            {
                char c = value[i];
                bool valid = c == '_'
                    || (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (i > 0 && c >= '0' && c <= '9');
                if (!valid)
                {
                    throw new ArgumentException(
                        "Identifier '" + value + "' may contain only letters, digits, and underscores and must not start with a digit.",
                        parameterName);
                }
            }
        }

        /// <summary>Quotes a pre-validated identifier with brackets.</summary>
        public static string Quote(string value) => "[" + value + "]";

        /// <summary>Encodes a value as an N-prefixed string literal.</summary>
        public static string Literal(string value) => "N'" + value.Replace("'", "''") + "'";
    }
}
