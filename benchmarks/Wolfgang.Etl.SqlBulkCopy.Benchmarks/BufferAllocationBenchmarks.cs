using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations.Schema;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;

namespace Wolfgang.Etl.SqlBulkCopy.Benchmarks;

/// <summary>
/// Allocation cost of the loader's row buffers (#607): a small load with a very large
/// <c>BatchSize</c>, where an up-front <c>BatchSize</c>-capacity buffer dwarfs the rows, and a
/// parent/child load over many parent batches, where the nested-table buffer is created once
/// per parent batch (also when no parent has children). Writes go to
/// <see cref="NoOpSqlBulkCopyWrapper"/>, so the figures are the loader's own allocations.
/// </summary>
[MemoryDiagnoser]
public class BufferAllocationBenchmarks
{
    // ReSharper disable UnusedAutoPropertyAccessor.Global -- read by the loader via reflection.
    [Table("BufferParents", Schema = "dbo")]
    public sealed record ParentRow
    {
        public int Id { get; init; }

        public IReadOnlyList<ChildRow> Children { get; init; } = Array.Empty<ChildRow>();
    }



    [Table("BufferChildren", Schema = "dbo")]
    public sealed record ChildRow
    {
        public int Id { get; init; }

        public int ParentId { get; init; }
    }
    // ReSharper restore UnusedAutoPropertyAccessor.Global

    private ParentRow[] _smallLoad = Array.Empty<ParentRow>();
    private ParentRow[] _parents = Array.Empty<ParentRow>();

    [Params(0, 3)]
    public int ChildrenPerParent { get; set; }



    [GlobalSetup]
    public void Setup()
    {
        _smallLoad = CreateParents(10, ChildrenPerParent);
        _parents = CreateParents(20_000, ChildrenPerParent);
    }



    /// <summary>10 parents with <c>BatchSize = 1_000_000</c>.</summary>
    [Benchmark]
    public Task SmallLoad_with_large_BatchSize() => LoadAsync(_smallLoad, batchSize: 1_000_000);



    /// <summary>20,000 parents in 20 parent batches of 1,000.</summary>
    [Benchmark]
    public Task ParentChild_load_over_many_parent_batches() => LoadAsync(_parents, batchSize: 1_000);



    private static async Task LoadAsync(ParentRow[] rows, int batchSize)
    {
        var loader = new SqlBulkCopyLoader<ParentRow>
        (
            new NoOpSqlBulkCopyWrapperFactory(),
            timer: null,
            options: new SqlBulkCopyLoaderOptions<ParentRow> { BatchSize = batchSize }
        );

        await loader.LoadAsync(ToAsyncEnumerable(rows)).ConfigureAwait(false);
    }



    private static ParentRow[] CreateParents(int count, int childrenPerParent)
    {
        var parents = new ParentRow[count];
        for (var i = 0; i < count; i++)
        {
            var children = new ChildRow[childrenPerParent];
            for (var c = 0; c < childrenPerParent; c++)
            {
                children[c] = new ChildRow { Id = (i * childrenPerParent) + c, ParentId = i };
            }

            parents[i] = new ParentRow { Id = i, Children = children };
        }

        return parents;
    }



    // Synchronous source exposed as IAsyncEnumerable; CS1998 is expected (see LoaderBenchmarks).
#pragma warning disable CS1998
    private static async IAsyncEnumerable<ParentRow> ToAsyncEnumerable(ParentRow[] rows)
    {
        foreach (var row in rows)
        {
            yield return row;
        }
    }
#pragma warning restore CS1998
}
