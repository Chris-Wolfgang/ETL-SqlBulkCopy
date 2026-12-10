using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Wolfgang.Etl.TestKit.Xunit;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// #729: the loader tests used to prove row counts, table names and mapping names only,
/// because the fake wrapper never read a cell. These pin the values each wrapper receives,
/// so a chunk with the right count but the wrong rows, or a nested batch read with the
/// parent's map, fails.
/// </summary>
public class WrittenValueTests
{
    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask;
    }



    [Fact]
    public async Task LoadAsync_when_items_exceed_BatchSize_writes_each_chunk_s_own_rows_and_batch_size()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            new ManualProgressTimer(),
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord> { BatchSize = 3 }
        );
        var items = Enumerable
            .Range(1, 7)
            .Select(i => new TestRecord { Id = i, Name = $"Item{i}", Amount = i * 10m })
            .ToList();

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal
        (
            new[] { new[] { 1, 2, 3 }, new[] { 4, 5, 6 }, new[] { 7 } },
            factory.CreatedWrappers.Select(w => w.Rows.Select(r => (int)r[0]!).ToArray())
        );
        Assert.Equal
        (
            new object?[] { 5, "Item5", 50m },
            factory.CreatedWrappers[1].Rows[1]
        );
        Assert.Equal
        (
            new[] { 3, 3, 1 },
            factory.CreatedWrappers.Select(w => w.BatchSize)
        );
    }



    [Fact]
    public async Task LoadAsync_with_nested_tables_writes_child_values_to_the_child_wrapper()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ParentRecord>(factory, new ManualProgressTimer(), logger: null);
        var items = new[]
        {
            new ParentRecord
            {
                ParentId = 1,
                Name = "Parent1",
                Children = new List<ChildRecord>
                {
                    new ChildRecord { ChildId = 10, Description = "Child10" },
                    new ChildRecord { ChildId = 11, Description = "Child11" },
                },
            },
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal
        (
            new object?[] { 1, "Parent1" },
            Assert.Single(factory.CreatedWrappers[0].Rows)
        );
        Assert.Equal
        (
            new[] { new object?[] { 10, "Child10" }, new object?[] { 11, "Child11" } },
            factory.CreatedWrappers[1].Rows
        );
    }
}
