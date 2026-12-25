using System;
using System.Linq;
using System.Reflection;
using Microsoft.Data.SqlClient;

namespace OutboxFlow.UnitTests.Infrastructure
{
    /// <summary>
    /// Creates <see cref="SqlException"/> instances with a given error number through the provider's non-public factory,
    /// since the type exposes no public constructor.
    /// </summary>
    public static class SqlExceptionFactory
    {
        private const BindingFlags NonPublicInstance = BindingFlags.NonPublic | BindingFlags.Instance;

        public static SqlException Create(int number, string message = "Simulated SQL Server error.")
        {
            ConstructorInfo errorCtor = typeof(SqlError)
                .GetConstructors(NonPublicInstance)
                .OrderByDescending(c => c.GetParameters().Length)
                .First();

            ParameterInfo[] errorParameters = errorCtor.GetParameters();
            object?[] errorArgs = new object?[errorParameters.Length];
            bool numberAssigned = false;
            for (int i = 0; i < errorParameters.Length; i++)
            {
                Type type = errorParameters[i].ParameterType;
                if (type == typeof(int))
                {
                    errorArgs[i] = numberAssigned ? 0 : number;
                    numberAssigned = true;
                }
                else if (type == typeof(byte))
                {
                    errorArgs[i] = (byte)14;
                }
                else if (type == typeof(uint))
                {
                    errorArgs[i] = 0u;
                }
                else if (type == typeof(string))
                {
                    errorArgs[i] = errorParameters[i].Name == "errorMessage" ? message : "fake";
                }
                else
                {
                    errorArgs[i] = type.IsValueType ? Activator.CreateInstance(type) : null;
                }
            }

            SqlError error = (SqlError)errorCtor.Invoke(errorArgs);

            ConstructorInfo collectionCtor = typeof(SqlErrorCollection).GetConstructors(NonPublicInstance).First(c => c.GetParameters().Length == 0);
            SqlErrorCollection collection = (SqlErrorCollection)collectionCtor.Invoke(null);
            MethodInfo add = typeof(SqlErrorCollection).GetMethod("Add", NonPublicInstance)
                ?? throw new InvalidOperationException("SqlErrorCollection.Add not found.");
            add.Invoke(collection, new object[] { error });

            MethodInfo create = typeof(SqlException)
                .GetMethods(BindingFlags.NonPublic | BindingFlags.Static)
                .Where(m => m.Name == "CreateException")
                .Where(m =>
                {
                    ParameterInfo[] p = m.GetParameters();
                    return p.Length >= 2 && p[0].ParameterType == typeof(SqlErrorCollection) && p[1].ParameterType == typeof(string);
                })
                .OrderBy(m => m.GetParameters().Length)
                .First();

            ParameterInfo[] createParameters = create.GetParameters();
            object?[] createArgs = new object?[createParameters.Length];
            createArgs[0] = collection;
            createArgs[1] = "11.0.0";
            for (int i = 2; i < createParameters.Length; i++)
            {
                Type type = createParameters[i].ParameterType;
                createArgs[i] = type.IsValueType ? Activator.CreateInstance(type) : null;
            }

            return (SqlException)create.Invoke(null, createArgs)!;
        }
    }
}
