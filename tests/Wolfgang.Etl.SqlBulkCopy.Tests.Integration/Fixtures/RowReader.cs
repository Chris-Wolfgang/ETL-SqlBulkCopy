using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures;

/// <summary>
/// Reads rows back out of SQL Server so the integration tests can assert the
/// values that <c>SqlBulkCopy</c> actually stored, not just how many rows landed.
/// </summary>
internal static class RowReader
{
    /// <summary>
    /// Runs <paramref name="query"/> and maps every row with <paramref name="map"/>.
    /// Pass <paramref name="transaction"/> to read inside an open transaction, which
    /// SqlClient requires for any command on a connection that has one.
    /// </summary>
    public static async Task<IReadOnlyList<T>> ReadAllAsync<T>
    (
        SqlConnection connection,
        string query,
        Func<SqlDataReader, T> map,
        SqlTransaction? transaction = null
    )
    {
        using var command = connection.CreateCommand();
        command.CommandText = query;
        command.Transaction = transaction;
        await using var reader = await command.ExecuteReaderAsync().ConfigureAwait(false);

        var rows = new List<T>();
        while (await reader.ReadAsync().ConfigureAwait(false))
        {
            rows.Add(map(reader));
        }

        return rows;
    }



    /// <summary>
    /// Returns the column's value, or <c>null</c> when it is SQL <c>NULL</c>.
    /// </summary>
    public static T? GetNullableStruct<T>(SqlDataReader reader, string column)
        where T : struct
    {
        var ordinal = reader.GetOrdinal(column);
        return reader.IsDBNull(ordinal)
            ? null
            : reader.GetFieldValue<T>(ordinal);
    }



    /// <summary>
    /// Returns the column's value, or <c>null</c> when it is SQL <c>NULL</c>.
    /// </summary>
    public static T? GetNullableClass<T>(SqlDataReader reader, string column)
        where T : class
    {
        var ordinal = reader.GetOrdinal(column);
        return reader.IsDBNull(ordinal)
            ? null
            : reader.GetFieldValue<T>(ordinal);
    }
}
