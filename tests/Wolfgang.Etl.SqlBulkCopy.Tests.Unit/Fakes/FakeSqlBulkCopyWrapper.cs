using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;

internal sealed class FakeSqlBulkCopyWrapper : ISqlBulkCopyWrapper
{
    private readonly List<(string Source, string Destination)> _columnMappings = new();
    private readonly List<int> _batchRowCounts = new();
    private readonly List<object?[]> _rows = new();



    public string DestinationTableName { get; set; } = string.Empty;

    public int BatchSize { get; set; }

    public int BulkCopyTimeout { get; set; }



    /// <summary>When set, <see cref="WriteToServerAsync"/> throws it instead of writing.</summary>
    public System.Exception? FailWith { get; set; }



    public IReadOnlyList<(string Source, string Destination)> ColumnMappings => _columnMappings;

    public IReadOnlyList<int> BatchRowCounts => _batchRowCounts;

    /// <summary>How many times <see cref="Dispose"/> ran: the loader must dispose each wrapper once.</summary>
    public int DisposeCount { get; private set; }

    /// <summary>
    /// Every row the reader produced, one value per field (<see cref="System.DBNull"/> read as
    /// <see langword="null"/>). Reading the cells runs the column getters and enum converters,
    /// as SqlBulkCopy does, so tests can assert the values written, not just the counts (#729).
    /// </summary>
    public IReadOnlyList<object?[]> Rows => _rows;



    public void AddColumnMapping(string sourceColumn, string destinationColumn)
    {
        _columnMappings.Add((sourceColumn, destinationColumn));
    }



    public async Task WriteToServerAsync(DbDataReader reader, CancellationToken cancellationToken)
    {
        if (FailWith is not null)
        {
            throw FailWith;
        }

        var rowCount = 0;
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var row = new object?[reader.FieldCount];
            for (var i = 0; i < row.Length; i++)
            {
                row[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            }

            _rows.Add(row);
            rowCount++;
        }

        _batchRowCounts.Add(rowCount);
    }



    public void Dispose()
    {
        DisposeCount++;
    }
}
