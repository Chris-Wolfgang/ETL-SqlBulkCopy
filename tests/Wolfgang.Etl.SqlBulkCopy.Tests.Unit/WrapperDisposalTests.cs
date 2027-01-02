using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// The loader owns every <see cref="ISqlBulkCopyWrapper"/> it creates and disposes each one
/// once, whether the write succeeds, fails or is cancelled (#862, flow-map invariant I4).
/// </summary>
public class WrapperDisposalTests
{
    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }



    private static SqlBulkCopyLoader<ParentRecord> CreateSut(FakeSqlBulkCopyWrapperFactory factory)
    {
        return new SqlBulkCopyLoader<ParentRecord>
        (
            factory,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentRecord> { BatchSize = 2 }
        );
    }



    private static IReadOnlyList<ParentRecord> CreateParents(int count)
    {
        return Enumerable
            .Range(1, count)
            .Select
            (
                i => new ParentRecord
                {
                    ParentId = i,
                    Name = $"p{i}",
                    Children = new List<ChildRecord> { new() { ChildId = i, Description = "c" } }
                }
            )
            .ToList();
    }



    [Fact]
    public async Task Every_wrapper_of_a_multi_batch_nested_load_is_disposed_once()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory);

        await sut.LoadAsync(ToAsyncEnumerableAsync(CreateParents(3)));

        // Two parent batches (2 + 1), each followed by its child batch.
        Assert.Equal
        (
            new[] { 1, 1, 1, 1 },
            factory.CreatedWrappers.Select(w => w.DisposeCount)
        );
    }



    [Fact]
    public async Task The_wrapper_of_a_failed_write_is_disposed_once()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory { FailOnWriteNumber = 2 };
        var sut = CreateSut(factory);

        await Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateParents(3)))
        );

        Assert.Equal
        (
            new[] { 1, 1 },
            factory.CreatedWrappers.Select(w => w.DisposeCount)
        );
    }



    [Fact]
    public async Task The_wrapper_of_a_cancelled_write_is_disposed_once()
    {
        using var cts = new CancellationTokenSource();
        var factory = new FakeSqlBulkCopyWrapperFactory { OnCreate = cts.Cancel };
        var sut = CreateSut(factory);

        await Assert.ThrowsAnyAsync<OperationCanceledException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateParents(3)), cts.Token)
        );

        var wrapper = Assert.Single(factory.CreatedWrappers);
        Assert.Empty(wrapper.BatchRowCounts);
        Assert.Equal(1, wrapper.DisposeCount);
    }
}
