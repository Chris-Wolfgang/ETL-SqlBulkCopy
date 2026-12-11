using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Wolfgang.Etl.TestKit.Xunit;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// #607: row buffers start small, grow toward BatchSize without overshooting it, and the
/// nested-table buffer is reused across flushes without leaking rows between batches.
/// </summary>
public class BufferAllocationTests
{
    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask;
    }



    [Theory]
    [InlineData(1, 1)]
    [InlineData(1024, 1024)]
    [InlineData(1025, 1024)]
    [InlineData(1_000_000, 1024)]
    public void InitialBufferCapacity_is_BatchSize_capped_at_MaxInitialBufferCapacity(int batchSize, int expected)
    {
        Assert.Equal(expected, SqlBulkCopyLoader<TestRecord>.InitialBufferCapacity(batchSize));
    }



    [Fact]
    public void AddToBuffer_grows_by_doubling_and_stops_exactly_at_BatchSize()
    {
        const int batchSize = 10_000;
        var buffer = new List<int>(SqlBulkCopyLoader<TestRecord>.InitialBufferCapacity(batchSize));
        var capacities = new List<int>();

        for (var i = 0; i < batchSize; i++)
        {
            SqlBulkCopyLoader<TestRecord>.AddToBuffer(buffer, i, batchSize);
            if (capacities.Count == 0 || capacities[capacities.Count - 1] != buffer.Capacity)
            {
                capacities.Add(buffer.Capacity);
            }
        }

        // List<T>'s own doubling would end at 16,384; the buffer is flushed at BatchSize.
        Assert.Equal(new[] { 1024, 2048, 4096, 8192, 10_000 }, capacities);
        Assert.Equal(Enumerable.Range(0, batchSize), buffer);
    }



    [Fact]
    public void AddToBuffer_when_BatchSize_was_lowered_below_the_capacity_does_not_shrink_the_buffer()
    {
        // A full buffer of 4 after BatchSize was lowered to 2 mid-load (the deprecated setter).
        // Capping the capacity at the new BatchSize would set it below Count and throw.
        var buffer = new List<int>(4) { 1, 2, 3, 4 };

        SqlBulkCopyLoader<TestRecord>.AddToBuffer(buffer, 5, batchSize: 2);

        Assert.Equal(new[] { 1, 2, 3, 4, 5 }, buffer);
    }



    [Fact]
    public async Task LoadAsync_when_nested_rows_span_several_flushes_writes_each_child_once_in_order()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ParentRecord>
        (
            factory,
            new ManualProgressTimer(),
            options: new SqlBulkCopyLoaderOptions<ParentRecord> { BatchSize = 2 }
        );
        var parent = new ParentRecord
        {
            ParentId = 1,
            Children = Enumerable
                .Range(1, 5)
                .Select(i => new ChildRecord { ChildId = i })
                .ToList(),
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { parent }));

        var childWrappers = factory.CreatedWrappers
            .Where(w => string.Equals(w.DestinationTableName, "[ChildRecords]", StringComparison.Ordinal))
            .ToList();
        Assert.Equal
        (
            new[] { 2, 2, 1 },
            childWrappers.SelectMany(w => w.BatchRowCounts)
        );
        Assert.Equal
        (
            new[] { 1, 2, 3, 4, 5 },
            childWrappers.SelectMany(w => w.Rows).Select(r => (int)r[0]!)
        );
    }



    [Fact]
    public async Task LoadAsync_when_no_parent_has_children_writes_no_child_table()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ParentRecord>
        (
            factory,
            new ManualProgressTimer(),
            options: new SqlBulkCopyLoaderOptions<ParentRecord> { BatchSize = 2 }
        );
        var parents = Enumerable
            .Range(1, 3)
            .Select(i => new ParentRecord { ParentId = i })
            .ToList();

        await sut.LoadAsync(ToAsyncEnumerableAsync(parents));

        Assert.DoesNotContain(factory.CreatedWrappers, w => string.Equals(w.DestinationTableName, "[ChildRecords]", StringComparison.Ordinal));
        Assert.Equal(3, factory.CreatedWrappers.SelectMany(w => w.Rows).Count());
    }
}
