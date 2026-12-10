using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Wolfgang.Etl.TestKit.Xunit;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// #734: loader option combinations that had no test.
/// </summary>
public class LoaderCombinationTests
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
    public async Task LoadAsync_with_MaximumItemCount_and_validation_Skip_counts_accepted_items_only()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ValidatableRecord>
        (
            factory,
            new ManualProgressTimer(),
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ValidatableRecord>
            {
                MaximumItemCount = 2,
                EnableDataValidation = true,
                ValidationFailureBehavior = ValidationFailureBehavior.Skip,
            }
        );
        var items = new[]
        {
            new ValidatableRecord { Id = 1, Name = "", Quantity = 5 },      // invalid: skipped, not counted
            new ValidatableRecord { Id = 2, Name = "Two", Quantity = 5 },
            new ValidatableRecord { Id = 3, Name = "Three", Quantity = 5 },
            new ValidatableRecord { Id = 4, Name = "Four", Quantity = 5 },  // past the limit
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal
        (
            new[] { 2, 3 },
            factory.CreatedWrappers.SelectMany(w => w.Rows).Select(r => (int)r[0]!)
        );
        Assert.Equal(2, sut.CurrentItemCount);
        Assert.Equal(1, sut.CurrentSkippedItemCount);
    }



    [Fact]
    public async Task LoadAsync_called_twice_with_MaximumItemCount_applies_the_limit_to_each_load()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            new ManualProgressTimer(),
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord> { MaximumItemCount = 2 }
        );
        var items = Enumerable
            .Range(1, 3)
            .Select(i => new TestRecord { Id = i, Name = $"Item{i}", Amount = i })
            .ToList();

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));
        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal
        (
            new[] { 1, 2, 1, 2 },
            factory.CreatedWrappers.SelectMany(w => w.Rows).Select(r => (int)r[0]!)
        );
    }



    [Fact]
    public async Task LoadAsync_in_dry_run_with_nested_tables_writes_nothing_but_counts_the_root_items()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ParentRecord>
        (
            factory,
            new ManualProgressTimer(),
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentRecord> { IsDryRun = true }
        );
        var items = new[]
        {
            new ParentRecord
            {
                ParentId = 1,
                Name = "Parent1",
                Children = new List<ChildRecord> { new ChildRecord { ChildId = 10, Description = "Child10" } },
            },
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal
        (
            new[] { "[ParentRecords]", "[ChildRecords]" },
            factory.CreatedWrappers.Select(w => w.DestinationTableName)
        );
        Assert.All(factory.CreatedWrappers, w => Assert.Empty(w.Rows));
        Assert.Equal(1, sut.CurrentItemCount);
    }
}
