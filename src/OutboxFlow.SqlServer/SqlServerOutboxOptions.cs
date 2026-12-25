using System;
using System.Data.Common;

namespace OutboxFlow.SqlServer
{
    /// <summary>
    /// Configuration of the SQL Server outbox and inbox stores.
    /// </summary>
    /// <remarks>
    /// Schema, prefix, and table names are validated as plain identifiers (letters, digits, and underscores) and are
    /// always emitted in bracket-quoted form, so they cannot be used to inject SQL.
    /// </remarks>
    public sealed class SqlServerOutboxOptions
    {
        /// <summary>
        /// Connection string used when the store opens its own connections. Required unless
        /// <see cref="ConnectionFactory"/> is provided.
        /// </summary>
        public string? ConnectionString { get; set; }

        /// <summary>Database schema that owns the tables. Default: <c>dbo</c>.</summary>
        public string SchemaName { get; set; } = "dbo";

        /// <summary>Optional prefix prepended to every table name. Default: empty.</summary>
        public string TablePrefix { get; set; } = string.Empty;

        /// <summary>Name of the outbox message table (without prefix). Default: <c>OutboxMessages</c>.</summary>
        public string OutboxTableName { get; set; } = "OutboxMessages";

        /// <summary>Name of the dead-letter table (without prefix). Default: <c>OutboxDeadLetters</c>.</summary>
        public string DeadLetterTableName { get; set; } = "OutboxDeadLetters";

        /// <summary>Name of the inbox deduplication table (without prefix). Default: <c>InboxProcessed</c>.</summary>
        public string InboxTableName { get; set; } = "InboxProcessed";

        /// <summary>Command timeout in seconds applied to every statement. Default: 30.</summary>
        public int CommandTimeoutSeconds { get; set; } = 30;

        /// <summary>
        /// Attempt limit stamped on messages enqueued without an explicit
        /// <see cref="Abstractions.OutboxMessage.MaxAttempts"/>. Default: 10.
        /// </summary>
        public int DefaultMaxAttempts { get; set; } = 10;

        /// <summary>
        /// Optional factory that creates a new, unopened connection for operations that do not receive a caller-owned
        /// connection. When <see langword="null"/>, a <c>SqlConnection</c> is created from <see cref="ConnectionString"/>.
        /// Connections returned by the factory are opened and disposed by the store.
        /// </summary>
        public Func<DbConnection>? ConnectionFactory { get; set; }

        /// <summary>
        /// Optional clock used to evaluate schedules and leases. When <see langword="null"/>,
        /// <see cref="DateTime.UtcNow"/> is used. All relay nodes should share a synchronized clock.
        /// </summary>
        public Func<DateTime>? UtcNowProvider { get; set; }

        /// <summary>Validates the option values.</summary>
        /// <exception cref="ArgumentException">A value is missing or invalid.</exception>
        public void Validate()
        {
            if (ConnectionFactory is null && string.IsNullOrWhiteSpace(ConnectionString))
            {
                throw new ArgumentException("Either ConnectionString or ConnectionFactory must be provided.", nameof(ConnectionString));
            }

            if (CommandTimeoutSeconds < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(CommandTimeoutSeconds), "CommandTimeoutSeconds must not be negative.");
            }

            if (DefaultMaxAttempts <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(DefaultMaxAttempts), "DefaultMaxAttempts must be greater than zero.");
            }

            SqlIdentifier.Validate(SchemaName, nameof(SchemaName), allowEmpty: false);
            SqlIdentifier.Validate(TablePrefix, nameof(TablePrefix), allowEmpty: true);
            SqlIdentifier.Validate(OutboxTableName, nameof(OutboxTableName), allowEmpty: false);
            SqlIdentifier.Validate(DeadLetterTableName, nameof(DeadLetterTableName), allowEmpty: false);
            SqlIdentifier.Validate(InboxTableName, nameof(InboxTableName), allowEmpty: false);
        }
    }
}
