#nullable disable

using System;
using System.Collections;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;

namespace OutboxFlow.UnitTests.Infrastructure
{
    /// <summary>Kind of execution requested on a fake command.</summary>
    public enum FakeCommandKind
    {
        NonQuery,
        Scalar,
        Reader,
    }

    /// <summary>Immutable record of a command executed against a <see cref="FakeDbConnection"/>.</summary>
    public sealed class FakeCommandCall
    {
        public FakeCommandCall(
            string commandText,
            IReadOnlyDictionary<string, object> parameters,
            IReadOnlyDictionary<string, DbType> parameterTypes,
            DbTransaction transaction,
            FakeCommandKind kind,
            int commandTimeout)
        {
            CommandText = commandText;
            Parameters = parameters;
            ParameterTypes = parameterTypes;
            Transaction = transaction;
            Kind = kind;
            CommandTimeout = commandTimeout;
        }

        public string CommandText { get; }

        /// <summary>Parameter values keyed by name without the "@" prefix; DBNull is reported as null.</summary>
        public IReadOnlyDictionary<string, object> Parameters { get; }

        public IReadOnlyDictionary<string, DbType> ParameterTypes { get; }

        public DbTransaction Transaction { get; }

        public FakeCommandKind Kind { get; }

        public int CommandTimeout { get; }
    }

    /// <summary>
    /// In-memory ADO.NET connection that records executed commands and answers them through a responder delegate.
    /// The responder returns an <see cref="int"/> (non-query), any value (scalar), a <see cref="DataTable"/> (reader),
    /// or an <see cref="Exception"/> to throw.
    /// </summary>
    public sealed class FakeDbConnection : DbConnection
    {
        private readonly object _gate = new object();
        private readonly List<FakeCommandCall> _calls = new List<FakeCommandCall>();
        private readonly List<FakeDbTransaction> _transactions = new List<FakeDbTransaction>();
        private ConnectionState _state = ConnectionState.Closed;

        public FakeDbConnection(Func<FakeCommandCall, object> responder = null)
        {
            Responder = responder ?? (call => call.Kind == FakeCommandKind.NonQuery ? (object)0 : null);
        }

        public Func<FakeCommandCall, object> Responder { get; set; }

        public bool IsDisposed { get; private set; }

        public int OpenCount { get; private set; }

        public int CloseCount { get; private set; }

        public IReadOnlyList<FakeCommandCall> Calls
        {
            get
            {
                lock (_gate)
                {
                    return _calls.ToList();
                }
            }
        }

        public IReadOnlyList<FakeDbTransaction> Transactions
        {
            get
            {
                lock (_gate)
                {
                    return _transactions.ToList();
                }
            }
        }

        public override string ConnectionString { get; set; } = "Data Source=fake;Initial Catalog=fake";

        public override string Database => "fake";

        public override string DataSource => "fake";

        public override string ServerVersion => "11.00.0000";

        public override ConnectionState State => _state;

        public override void ChangeDatabase(string databaseName)
        {
        }

        public override void Close()
        {
            if (_state != ConnectionState.Closed)
            {
                CloseCount++;
            }

            _state = ConnectionState.Closed;
        }

        public override void Open()
        {
            if (IsDisposed)
            {
                throw new ObjectDisposedException(nameof(FakeDbConnection));
            }

            _state = ConnectionState.Open;
            OpenCount++;
        }

        internal object Execute(FakeDbCommand command, FakeCommandKind kind)
        {
            if (IsDisposed)
            {
                throw new ObjectDisposedException(nameof(FakeDbConnection));
            }

            if (_state != ConnectionState.Open)
            {
                throw new InvalidOperationException("Connection is not open.");
            }

            Dictionary<string, object> values = new Dictionary<string, object>(StringComparer.OrdinalIgnoreCase);
            Dictionary<string, DbType> types = new Dictionary<string, DbType>(StringComparer.OrdinalIgnoreCase);
            foreach (DbParameter parameter in command.Parameters)
            {
                string name = parameter.ParameterName.TrimStart('@');
                values[name] = parameter.Value is DBNull ? null : parameter.Value;
                types[name] = parameter.DbType;
            }

            FakeCommandCall call = new FakeCommandCall(
                command.CommandText,
                values,
                types,
                command.Transaction,
                kind,
                command.CommandTimeout);

            lock (_gate)
            {
                _calls.Add(call);
            }

            object result = Responder(call);
            if (result is Exception exception)
            {
                throw exception;
            }

            return result;
        }

        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
        {
            FakeDbTransaction transaction = new FakeDbTransaction(this, isolationLevel);
            lock (_gate)
            {
                _transactions.Add(transaction);
            }

            return transaction;
        }

        protected override DbCommand CreateDbCommand() => new FakeDbCommand(this);

        protected override void Dispose(bool disposing)
        {
            IsDisposed = true;
            _state = ConnectionState.Closed;
            base.Dispose(disposing);
        }
    }

    public sealed class FakeDbTransaction : DbTransaction
    {
        private readonly FakeDbConnection _connection;

        public FakeDbTransaction(FakeDbConnection connection, IsolationLevel isolationLevel)
        {
            _connection = connection;
            IsolationLevel = isolationLevel;
        }

        public override IsolationLevel IsolationLevel { get; }

        public bool Committed { get; private set; }

        public bool RolledBack { get; private set; }

        public bool IsDisposed { get; private set; }

        protected override DbConnection DbConnection => _connection;

        public override void Commit()
        {
            if (IsDisposed)
            {
                throw new ObjectDisposedException(nameof(FakeDbTransaction));
            }

            Committed = true;
        }

        public override void Rollback()
        {
            RolledBack = true;
        }

        protected override void Dispose(bool disposing)
        {
            if (!Committed)
            {
                RolledBack = true;
            }

            IsDisposed = true;
            base.Dispose(disposing);
        }
    }

    public sealed class FakeDbCommand : DbCommand
    {
        private readonly FakeDbParameterCollection _parameters = new FakeDbParameterCollection();

        public FakeDbCommand(FakeDbConnection connection)
        {
            DbConnection = connection;
        }

        public override string CommandText { get; set; } = string.Empty;

        public override int CommandTimeout { get; set; } = 30;

        public override CommandType CommandType { get; set; } = CommandType.Text;

        public override bool DesignTimeVisible { get; set; }

        public override UpdateRowSource UpdatedRowSource { get; set; }

        protected override DbConnection DbConnection { get; set; }

        protected override DbParameterCollection DbParameterCollection => _parameters;

        protected override DbTransaction DbTransaction { get; set; }

        public override void Cancel()
        {
        }

        public override int ExecuteNonQuery()
        {
            object result = Fake.Execute(this, FakeCommandKind.NonQuery);
            return result is null ? 0 : Convert.ToInt32(result, System.Globalization.CultureInfo.InvariantCulture);
        }

        public override object ExecuteScalar() => Fake.Execute(this, FakeCommandKind.Scalar);

        public override void Prepare()
        {
        }

        protected override DbParameter CreateDbParameter() => new FakeDbParameter();

        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
        {
            object result = Fake.Execute(this, FakeCommandKind.Reader);
            DataTable table = result as DataTable ?? new DataTable();
            return table.CreateDataReader();
        }

        private FakeDbConnection Fake => (FakeDbConnection)DbConnection;
    }

    public sealed class FakeDbParameter : DbParameter
    {
        public override DbType DbType { get; set; } = DbType.String;

        public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;

        public override bool IsNullable { get; set; }

        public override string ParameterName { get; set; } = string.Empty;

        public override int Size { get; set; }

        public override string SourceColumn { get; set; } = string.Empty;

        public override bool SourceColumnNullMapping { get; set; }

        public override object Value { get; set; }

        public override void ResetDbType() => DbType = DbType.String;
    }

    public sealed class FakeDbParameterCollection : DbParameterCollection
    {
        private readonly List<DbParameter> _items = new List<DbParameter>();

        public override int Count => _items.Count;

        public override object SyncRoot => _items;

        public override int Add(object value)
        {
            _items.Add((DbParameter)value);
            return _items.Count - 1;
        }

        public override void AddRange(Array values)
        {
            foreach (object value in values)
            {
                Add(value);
            }
        }

        public override void Clear() => _items.Clear();

        public override bool Contains(object value) => _items.Contains((DbParameter)value);

        public override bool Contains(string value) => IndexOf(value) >= 0;

        public override void CopyTo(Array array, int index) => ((ICollection)_items).CopyTo(array, index);

        public override IEnumerator GetEnumerator() => _items.GetEnumerator();

        public override int IndexOf(object value) => _items.IndexOf((DbParameter)value);

        public override int IndexOf(string parameterName) =>
            _items.FindIndex(p => string.Equals(
                p.ParameterName.TrimStart('@'),
                parameterName.TrimStart('@'),
                StringComparison.OrdinalIgnoreCase));

        public override void Insert(int index, object value) => _items.Insert(index, (DbParameter)value);

        public override void Remove(object value) => _items.Remove((DbParameter)value);

        public override void RemoveAt(int index) => _items.RemoveAt(index);

        public override void RemoveAt(string parameterName) => _items.RemoveAt(IndexOf(parameterName));

        protected override DbParameter GetParameter(int index) => _items[index];

        protected override DbParameter GetParameter(string parameterName) => _items[IndexOf(parameterName)];

        protected override void SetParameter(int index, DbParameter value) => _items[index] = value;

        protected override void SetParameter(string parameterName, DbParameter value) => _items[IndexOf(parameterName)] = value;
    }
}
