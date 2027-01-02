using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// The built-in pre-action SQL runs under the load's own cancellation token, so a long
/// <c>DELETE</c> can be cancelled by the caller (#863, flow-map invariant I2).
/// </summary>
public class PreActionCancellationTests
{
    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }



    private static SqlBulkCopyLoader<TestRecord> CreateSut(FakeSqlCommandExecutor executor)
    {
        return new SqlBulkCopyLoader<TestRecord>
        (
            new FakeSqlBulkCopyWrapperFactory(),
            executor,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord> { PreAction = PreAction.DeleteAllRecords }
        );
    }



    [Fact]
    public async Task The_pre_action_command_receives_the_token_passed_to_LoadAsync()
    {
        using var cts = new CancellationTokenSource();
        var executor = new FakeSqlCommandExecutor();
        var sut = CreateSut(executor);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new TestRecord { Id = 1 } }), cts.Token);

        var command = Assert.Single(executor.ExecutedCommands);
        Assert.Equal(cts.Token, command.Token);
    }



    [Fact]
    public async Task A_token_cancelled_before_the_load_issues_no_pre_action_command()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var executor = new FakeSqlCommandExecutor();
        var sut = CreateSut(executor);

        await Assert.ThrowsAnyAsync<OperationCanceledException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new TestRecord { Id = 1 } }), cts.Token)
        );

        Assert.Empty(executor.ExecutedCommands);
    }
}
