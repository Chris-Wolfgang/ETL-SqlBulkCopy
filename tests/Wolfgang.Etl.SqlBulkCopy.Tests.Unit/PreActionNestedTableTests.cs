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
/// #606: the built-in pre-actions clear every table the load writes, children before
/// parents and each table once, not only the destination table.
/// </summary>
public class PreActionNestedTableTests
{
    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask;
    }



    private static (SqlBulkCopyLoader<TRecord> Sut, FakeSqlCommandExecutor Executor) CreateSut<TRecord>
    (
        PreAction preAction
    )
        where TRecord : notnull
    {
        var executor = new FakeSqlCommandExecutor();
        var sut = new SqlBulkCopyLoader<TRecord>
        (
            new FakeSqlBulkCopyWrapperFactory(),
            new ManualProgressTimer(),
            executor,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TRecord> { PreAction = preAction }
        );

        return (sut, executor);
    }



    [Fact]
    public async Task LoadAsync_when_PreAction_is_DeleteAllRecords_with_nested_collection_deletes_the_child_table_before_the_parent()
    {
        var (sut, executor) = CreateSut<ParentRecord>(PreAction.DeleteAllRecords);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new ParentRecord { ParentId = 1 } }));

        Assert.Equal
        (
            new[] { "DELETE FROM [ChildRecords]", "DELETE FROM [ParentRecords]" },
            executor.ExecutedCommands.Select(c => c.CommandText)
        );
    }



    [Fact]
    public async Task LoadAsync_when_PreAction_is_TruncateTable_with_grandchildren_truncates_deepest_table_first()
    {
        var (sut, executor) = CreateSut<GrandparentRecord>(PreAction.TruncateTable);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new GrandparentRecord { GrandparentId = 1 } }));

        Assert.Equal
        (
            new[]
            {
                "TRUNCATE TABLE [GrandchildRecords]",
                "TRUNCATE TABLE [IntermediateRecords]",
                "TRUNCATE TABLE [GrandparentRecords]",
            },
            executor.ExecutedCommands.Select(c => c.CommandText)
        );
    }



    [Fact]
    public async Task LoadAsync_when_PreAction_is_DeleteAllRecords_and_a_table_is_reached_twice_clears_it_once()
    {
        var (sut, executor) = CreateSut<TwinChildCollectionsRecord>(PreAction.DeleteAllRecords);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new TwinChildCollectionsRecord { TwinParentId = 1 } }));

        Assert.Equal
        (
            new[] { "DELETE FROM [ChildRecords]", "DELETE FROM [TwinParents]" },
            executor.ExecutedCommands.Select(c => c.CommandText)
        );
    }



    [Theory]
    [InlineData(PreAction.DeleteAllRecords, "DELETE FROM [ChildRecords]")]
    [InlineData(PreAction.TruncateTable, "TRUNCATE TABLE [ChildRecords]")]
    public async Task LoadAsync_when_root_is_NotMapped_with_nested_collection_clears_only_the_nested_table
    (
        PreAction preAction,
        string expectedCommand
    )
    {
        var (sut, executor) = CreateSut<NotMappedWithChildrenRecord>(preAction);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new NotMappedWithChildrenRecord { Id = 1 } }));

        Assert.Equal
        (
            new[] { expectedCommand },
            executor.ExecutedCommands.Select(c => c.CommandText)
        );
    }



    [Theory]
    [InlineData(PreAction.DeleteAllRecords)]
    [InlineData(PreAction.TruncateTable)]
    public async Task LoadAsync_when_no_table_is_mapped_throws_before_issuing_any_command(PreAction preAction)
    {
        var (sut, executor) = CreateSut<NotMappedTypeRecord>(preAction);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new NotMappedTypeRecord { Id = 1 } }))
        );

        Assert.Equal
        (
            $"PreAction is {preAction} but neither the type nor any nested collection is mapped to a table.",
            ex.Message
        );
        Assert.Empty(executor.ExecutedCommands);
    }
}
