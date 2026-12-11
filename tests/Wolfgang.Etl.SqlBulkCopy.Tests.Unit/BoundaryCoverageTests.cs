using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Wolfgang.Etl.TestKit.Xunit;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// Covers boundaries the source handles explicitly but no test exercised.
/// </summary>
public class BoundaryCoverageTests
{
    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }



    [Fact]
    public void Create_when_enum_has_an_unsupported_underlying_type_rejects_only_that_property()
    {
        // TypeMap gates enum columns on the underlying integral type being in
        // SupportedColumnTypes. sbyte/ushort/uint/ulong are deliberately absent
        // (SQL Server has no unsigned integer types), but nothing asserted it —
        // a mutation to `return true` would have gone unnoticed. Since #658 the
        // rejected property makes the map throw; the message names only Unsigned,
        // so the supported sibling Id passed the same gate.
        var ex = Assert.Throws<InvalidOperationException>(() => TypeMap.Create(typeof(UnsupportedEnumRecord)));

        Assert.Equal
        (
            "Type 'UnsupportedEnumRecord' has properties whose type is not a supported column type: " +
            "Unsigned. Mark them [NotMapped] to exclude them, or change them to a supported type.",
            ex.Message
        );
    }



    [Fact]
    public async Task LoadAsync_when_not_cancelled_writes_every_parent_and_child_row()
    {
        // Baseline for the nested-traversal cancellation checks (pinned by
        // LoaderWritePathMutationHardeningTests): with nothing cancelling, a
        // nested graph runs to completion and every row is written.
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ParentRecord>
        (
            factory,
            new ManualProgressTimer(),
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentRecord>
            {
                BatchSize = 100
            }
        );

        var parents = Enumerable.Range(1, 3)
            .Select(i => new ParentRecord
            {
                ParentId = i,
                Name = $"p{i}",
                Children = Enumerable.Range(1, 2)
                    .Select(c => new ChildRecord { ChildId = c, Description = $"c{c}" })
                    .ToList()
            })
            .ToList();

        await sut.LoadAsync(ToAsyncEnumerableAsync(parents), CancellationToken.None);

        Assert.Equal
        (
            (3, 6),
            (RowsWritten(factory, "[ParentRecords]"), RowsWritten(factory, "[ChildRecords]"))
        );
    }



    private static int RowsWritten(FakeSqlBulkCopyWrapperFactory factory, string destinationTable) =>
        factory.CreatedWrappers
            .Where(w => string.Equals(w.DestinationTableName, destinationTable, StringComparison.Ordinal))
            .Sum(w => w.BatchRowCounts.Sum());
}
