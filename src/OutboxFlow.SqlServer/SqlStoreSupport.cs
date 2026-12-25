using System;
using System.Data;
using System.Threading;
using Dapper;
using Microsoft.Data.SqlClient;

namespace OutboxFlow.SqlServer
{
    /// <summary>
    /// Shared helpers of the SQL Server stores.
    /// </summary>
    internal static class SqlStoreSupport
    {
        /// <summary>SQL Server error number raised for a violated PRIMARY KEY or UNIQUE constraint.</summary>
        public const int UniqueConstraintViolation = 2627;

        /// <summary>SQL Server error number raised for a duplicate key row in a unique index.</summary>
        public const int UniqueIndexViolation = 2601;

        public static Func<DateTime> CreateClock(SqlServerOutboxOptions options)
        {
            Func<DateTime>? provider = options.UtcNowProvider;
            if (provider is null)
            {
                return () => DateTime.UtcNow;
            }

            return () => ToUtc(provider());
        }

        public static DateTime ToUtc(DateTime value)
        {
            switch (value.Kind)
            {
                case DateTimeKind.Utc:
                    return value;
                case DateTimeKind.Local:
                    return value.ToUniversalTime();
                default:
                    return DateTime.SpecifyKind(value, DateTimeKind.Utc);
            }
        }

        public static DateTime? ToUtc(DateTime? value) => value.HasValue ? ToUtc(value.Value) : (DateTime?)null;

        public static void AddUtc(DynamicParameters parameters, string name, DateTime? value) =>
            parameters.Add(name, value.HasValue ? ToUtc(value.Value) : (DateTime?)null, DbType.DateTime2);

        public static void AddString(DynamicParameters parameters, string name, string? value, int size) =>
            parameters.Add(name, value, DbType.String, size: size);

        public static string? Truncate(string? value, int maxLength) =>
            value is null || value.Length <= maxLength ? value : value.Substring(0, maxLength);

        public static CommandDefinition Command(
            string sql,
            DynamicParameters parameters,
            SqlConnectionScope scope,
            SqlServerOutboxOptions options,
            CancellationToken cancellationToken) =>
            new CommandDefinition(
                sql,
                parameters,
                scope.Transaction,
                options.CommandTimeoutSeconds,
                CommandType.Text,
                CommandFlags.Buffered,
                cancellationToken);

        /// <summary>Determines whether an exception reports a duplicate key (error 2627 or 2601).</summary>
        /// <param name="exception">The exception to inspect, including inner exceptions.</param>
        /// <returns><see langword="true"/> when a duplicate key violation is reported.</returns>
        public static bool IsDuplicateKey(Exception? exception)
        {
            for (Exception? current = exception; current is not null; current = current.InnerException)
            {
                if (current is SqlException sqlException)
                {
                    if (IsDuplicateKeyNumber(sqlException.Number))
                    {
                        return true;
                    }

                    foreach (SqlError error in sqlException.Errors)
                    {
                        if (IsDuplicateKeyNumber(error.Number))
                        {
                            return true;
                        }
                    }
                }
            }

            return false;
        }

        private static bool IsDuplicateKeyNumber(int number) =>
            number == UniqueConstraintViolation || number == UniqueIndexViolation;
    }
}
