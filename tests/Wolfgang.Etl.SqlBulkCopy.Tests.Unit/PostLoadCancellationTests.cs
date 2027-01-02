using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;
#if NETCOREAPP3_1
using SkippableFactAttribute = Wolfgang.Etl.SqlBulkCopy.Tests.Unit.NetCoreApp31SkippedFactAttribute;
#endif

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// A load that is cancelled as its source ends surfaces the cancellation and does not run
/// the post-action (#851, flow-map invariants I2 and I8).
/// </summary>
public class PostLoadCancellationTests
{
    // Cancels and then ends without throwing, as a source that treats its token as
    // "stop early" does.
    private static async IAsyncEnumerable<TestRecord> EndQuietlyOnCancelAsync
    (
        IEnumerable<TestRecord> items,
        CancellationTokenSource cts
    )
    {
        foreach (var item in items)
        {
            yield return item;
        }

        cts.Cancel();
        await Task.CompletedTask.ConfigureAwait(false);
    }



    [Fact]
    public async Task A_source_that_ends_quietly_on_cancellation_does_not_complete_the_load()
    {
        // Two items at BatchSize 2: the last batch is already written when the source cancels,
        // so no later write observes the token.
        using var cts = new CancellationTokenSource();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            new FakeSqlBulkCopyWrapperFactory(),
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord> { BatchSize = 2 }
        );
        var items = new[] { new TestRecord { Id = 1 }, new TestRecord { Id = 2 } };

        await Assert.ThrowsAnyAsync<OperationCanceledException>
        (
            () => sut.LoadAsync(EndQuietlyOnCancelAsync(items, cts), cts.Token)
        );

        Assert.Equal(2, sut.CurrentItemCount);
    }



    [SkippableFact]
    public async Task A_cancelled_load_does_not_run_the_post_action()
    {
        SqlConnectionAvailability.SkipUnlessConstructible();

        using var cts = new CancellationTokenSource();
        using var connection = new SqlConnection("Server=.;Encrypt=True;");
        var actions = new RecordingCustomActions();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            connection,
            new SqlBulkCopyLoaderOptions<TestRecord>
            {
                PostAction = PostAction.CustomAction,
                PostLoadCustomAction = actions.PostLoadAsync
            }
        );

        await Assert.ThrowsAnyAsync<OperationCanceledException>
        (
            () => sut.LoadAsync(EndQuietlyOnCancelAsync(Array.Empty<TestRecord>(), cts), cts.Token)
        );

        Assert.Empty(actions.PostLoadCalls);
    }
}
