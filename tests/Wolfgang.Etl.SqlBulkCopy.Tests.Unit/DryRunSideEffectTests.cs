using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// A dry run must not run the pre-action or the post-action: a configured
/// <c>TRUNCATE</c> would otherwise wipe the destination on a run that promised no
/// side effects (#861, flow-map invariant I7).
/// </summary>
public class DryRunSideEffectTests
{
    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }



    private static IAsyncEnumerable<ParentRecord> OneParentWithAChildAsync()
    {
        return ToAsyncEnumerableAsync
        (
            new[]
            {
                new ParentRecord
                {
                    ParentId = 1,
                    Name = "p",
                    Children = new List<ChildRecord> { new() { ChildId = 10, Description = "c" } }
                }
            }
        );
    }



    [Fact]
    public async Task The_recorder_these_tests_rely_on_sees_an_invocation()
    {
        var actions = new RecordingCustomActions();

        await actions.PreLoadAsync(null!);
        await actions.PostLoadAsync(null!);

        Assert.Single(actions.PreLoadCalls);
        Assert.Single(actions.PostLoadCalls);
    }



    [Theory]
    [InlineData(PreAction.DeleteAllRecords)]
    [InlineData(PreAction.TruncateTable)]
    public async Task A_dry_run_issues_no_built_in_pre_action_SQL(PreAction preAction)
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var executor = new FakeSqlCommandExecutor();
        var sut = new SqlBulkCopyLoader<ParentRecord>
        (
            factory,
            executor,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentRecord>
            {
                IsDryRun = true,
                PreAction = preAction
            }
        );

        await sut.LoadAsync(OneParentWithAChildAsync());

        Assert.Empty(executor.ExecutedCommands);
        Assert.Empty(factory.CreatedWrappers.SelectMany(w => w.BatchRowCounts));
        Assert.Equal(1, sut.CurrentItemCount);
    }



    [Fact]
    public async Task A_dry_run_invokes_neither_custom_action()
    {
        // This loader has no SqlConnection, so reaching either action would also throw.
        var actions = new RecordingCustomActions();
        var logger = new RecordingLogger();
        var sut = new SqlBulkCopyLoader<ParentRecord>
        (
            new FakeSqlBulkCopyWrapperFactory(),
            logger: logger,
            options: new SqlBulkCopyLoaderOptions<ParentRecord>
            {
                IsDryRun = true,
                PreAction = PreAction.CustomAction,
                PreLoadCustomAction = actions.PreLoadAsync,
                PostAction = PostAction.CustomAction,
                PostLoadCustomAction = actions.PostLoadAsync
            }
        );

        await sut.LoadAsync(OneParentWithAChildAsync());

        Assert.Empty(actions.PreLoadCalls);
        Assert.Empty(actions.PostLoadCalls);
        Assert.DoesNotContain(logger.Entries, e => e.StartsWith("Executing ", StringComparison.Ordinal));
        Assert.Equal(1, sut.CurrentItemCount);
    }
}
