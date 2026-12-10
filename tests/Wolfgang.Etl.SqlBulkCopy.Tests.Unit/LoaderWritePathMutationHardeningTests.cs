using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Wolfgang.Etl.TestKit.Xunit;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// Pins <see cref="SqlBulkCopyLoader{TRecord}"/> write-path behaviour that the Stryker
/// run on main 1fa6c9c (issue #414) left unproven: value-type records, cancellation
/// inside the nested-table traversal, the nested Skip filter's validation gate, and the
/// flush of a full nested buffer before its siblings are read. Each test names the
/// mutant it kills.
/// </summary>
public class LoaderWritePathMutationHardeningTests
{
    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            await Task.Yield();
            yield return item;
        }
    }



    // Kills SqlBulkCopyLoader.cs:810 (conditional forced false): a List of a value type
    // is not an IReadOnlyList<object>, so skipping the boxing copy throws
    // InvalidCastException instead of writing the rows.
    [Fact]
    public async Task LoadAsync_when_TRecord_is_a_value_type_writes_every_row()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ValueTypeRecord>(factory, new ManualProgressTimer());

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new ValueTypeRecord { Id = 1 }, new ValueTypeRecord { Id = 2 } }));

        var wrapper = Assert.Single(factory.CreatedWrappers);
        Assert.Equal(new[] { 2 }, wrapper.BatchRowCounts);
        Assert.Equal("[ValueTypeRecord]", wrapper.DestinationTableName);
        Assert.Equal((nameof(ValueTypeRecord.Id), nameof(ValueTypeRecord.Id)), Assert.Single(wrapper.ColumnMappings));
    }



    // Kills SqlBulkCopyLoader.cs:894 (statement removed): cancellation requested while the
    // root table is written must stop the nested traversal at the first parent, even when
    // that parent has no children (so the per-child check never runs).
    [Fact]
    public async Task LoadAsync_when_cancelled_during_the_root_write_throws_before_traversing_children()
    {
        using var cts = new CancellationTokenSource();
        var factory = new CancellingWrapperFactory(cts, cancelAfterWrites: 1);
        var sut = new SqlBulkCopyLoader<ParentRecord>(factory, new ManualProgressTimer());

        var items = new[] { new ParentRecord { ParentId = 1 } };

        await Assert.ThrowsAnyAsync<OperationCanceledException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items), cts.Token)
        );

        Assert.Equal(new[] { "[ParentRecords]" }, factory.WrittenTables);
    }



    // Kills SqlBulkCopyLoader.cs:898 (statement removed): cancellation requested while a
    // full nested buffer is written must stop before the next child of the same parent is
    // buffered and written. Without the check a third wrapper is created for it.
    [Fact]
    public async Task LoadAsync_when_cancelled_during_a_nested_write_creates_no_wrapper_for_the_next_child()
    {
        using var cts = new CancellationTokenSource();
        var factory = new CancellingWrapperFactory(cts, cancelAfterWrites: 2);
        var sut = new SqlBulkCopyLoader<ParentRecord>
        (
            factory,
            new ManualProgressTimer(),
            options: new SqlBulkCopyLoaderOptions<ParentRecord> { BatchSize = 1 }
        );

        var items = new[]
        {
            new ParentRecord
            {
                ParentId = 1,
                Children = [new ChildRecord { ChildId = 10 }, new ChildRecord { ChildId = 11 }]
            }
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items), cts.Token)
        );

        Assert.Equal(2, factory.CreatedCount);
        Assert.Equal(new[] { "[ParentRecords]", "[ChildRecords]" }, factory.WrittenTables);
    }



    // Kills SqlBulkCopyLoader.cs:904 (&& to ||): ValidationFailureBehavior.Skip filters
    // nested children only when validation is enabled. With validation off, an invalid
    // child is still written.
    [Fact]
    public async Task LoadAsync_when_validation_is_disabled_and_behavior_is_Skip_writes_an_invalid_child()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ParentWithValidatableChildren>
        (
            factory,
            new ManualProgressTimer(),
            options: new SqlBulkCopyLoaderOptions<ParentWithValidatableChildren>
            {
                EnableDataValidation = false,
                ValidationFailureBehavior = ValidationFailureBehavior.Skip
            }
        );

        var items = new[]
        {
            new ParentWithValidatableChildren
            {
                Id = 1,
                Children = [new ValidatableChild { Id = 10, Name = "", Quantity = 5 }] // Required fails
            }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        var childWrapper = Assert.Single
        (
            factory.CreatedWrappers,
            w => string.Equals(w.DestinationTableName, "[Children]", StringComparison.Ordinal)
        );
        Assert.Equal(new[] { 1 }, childWrapper.BatchRowCounts);
    }



    // Kills SqlBulkCopyLoader.cs:918 (block removal): a nested buffer that reaches
    // BatchSize is written, grandchildren included, before the next sibling is read.
    // Without the flush every child is written first and all grandchildren after.
    [Fact]
    public async Task LoadAsync_when_a_nested_buffer_fills_writes_it_and_its_grandchildren_before_the_next_child()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<GrandparentRecord>
        (
            factory,
            new ManualProgressTimer(),
            options: new SqlBulkCopyLoaderOptions<GrandparentRecord> { BatchSize = 1 }
        );

        var items = new[]
        {
            new GrandparentRecord
            {
                GrandparentId = 1,
                Children =
                [
                    new IntermediateRecord { IntermediateId = 10, Grandchildren = [new GrandchildRecord { GrandchildId = 100 }] },
                    new IntermediateRecord { IntermediateId = 11, Grandchildren = [new GrandchildRecord { GrandchildId = 110 }] },
                ]
            }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal
        (
            new[]
            {
                "[GrandparentRecords]",
                "[IntermediateRecords]",
                "[GrandchildRecords]",
                "[IntermediateRecords]",
                "[GrandchildRecords]",
            },
            factory.CreatedWrappers.Select(w => w.DestinationTableName)
        );
    }



    // Kills SqlBulkCopyLoader.cs:845 (arithmetic, items.Count - offset to items.Count + offset).
    // A batch only holds more rows than BatchSize when the deprecated setter lowers BatchSize
    // after the rows were buffered; the loader then splits the batch, and the last chunk is
    // the remainder. The mutant sizes that chunk at BatchSize and reads past the batch.
    [Fact]
    public async Task LoadAsync_when_BatchSize_is_lowered_mid_load_splits_the_pending_batch_with_a_remainder()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            new ManualProgressTimer(),
            options: new SqlBulkCopyLoaderOptions<TestRecord> { BatchSize = 10 }
        );

        await sut.LoadAsync(LowerBatchSizeAfterLastItemAsync(sut, CreateTestItems(3), newBatchSize: 2));

        Assert.Equal
        (
            new[] { 2, 1 },
            factory.CreatedWrappers.SelectMany(w => w.BatchRowCounts)
        );
    }



#pragma warning disable CS0618 // the deprecated setter is the only way to change BatchSize mid-load
    private static async IAsyncEnumerable<TestRecord> LowerBatchSizeAfterLastItemAsync
    (
        SqlBulkCopyLoader<TestRecord> sut,
        IEnumerable<TestRecord> items,
        int newBatchSize
    )
    {
        foreach (var item in items)
        {
            await Task.Yield();
            yield return item;
        }

        sut.BatchSize = newBatchSize;
    }
#pragma warning restore CS0618



    // Kills the NoCoverage statement mutant on the loop-top `break` in LoadWorkerAsync (#414).
    // MaximumItemCount must be at least 1, and the end-of-loop check stops the loop as soon as
    // the limit is reached, so the top check only fires when the limit is lowered while the
    // loader waits for the next item. Without it, item 2 would be accepted before the
    // end-of-loop check stopped the load.
    [Fact]
    public async Task LoadAsync_when_MaximumItemCount_is_lowered_mid_load_stops_before_accepting_the_next_item()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            new ManualProgressTimer(),
            options: new SqlBulkCopyLoaderOptions<TestRecord> { MaximumItemCount = 10 }
        );

        await sut.LoadAsync(LowerMaximumItemCountAfterFirstItemAsync(sut, CreateTestItems(3)));

        Assert.Equal
        (
            new[] { 1 },
            factory.CreatedWrappers.SelectMany(w => w.Rows).Select(r => (int)r[0]!)
        );
        Assert.Equal(1, sut.CurrentItemCount);
    }



#pragma warning disable CS0618 // the deprecated setter is the only way to change MaximumItemCount mid-load
    private static async IAsyncEnumerable<TestRecord> LowerMaximumItemCountAfterFirstItemAsync
    (
        SqlBulkCopyLoader<TestRecord> sut,
        IEnumerable<TestRecord> items
    )
    {
        var first = true;
        foreach (var item in items)
        {
            await Task.Yield();
            yield return item;

            if (first)
            {
                sut.MaximumItemCount = 1;
                first = false;
            }
        }
    }
#pragma warning restore CS0618



    private static IEnumerable<TestRecord> CreateTestItems(int count) =>
        Enumerable
            .Range(1, count)
            .Select(i => new TestRecord { Id = i, Name = $"Name{i}" });



    [ExcludeFromCodeCoverage]
    private readonly record struct ValueTypeRecord
    {
        public int Id { get; init; }
    }



    // Cancels the token once the configured number of tables has been written, so a test
    // can request cancellation at an exact point inside the loader's write path.
    private sealed class CancellingWrapperFactory : ISqlBulkCopyWrapperFactory
    {
        private readonly CancellationTokenSource _cts;
        private readonly int _cancelAfterWrites;
        private readonly List<string> _writtenTables = new();



        public CancellingWrapperFactory(CancellationTokenSource cts, int cancelAfterWrites)
        {
            _cts = cts;
            _cancelAfterWrites = cancelAfterWrites;
        }



        public int CreatedCount { get; private set; }



        public IReadOnlyList<string> WrittenTables => _writtenTables;



        public ISqlBulkCopyWrapper Create()
        {
            CreatedCount++;
            return new CancellingWrapper(this);
        }



        private void OnWritten(string tableName)
        {
            _writtenTables.Add(tableName);
            if (_writtenTables.Count == _cancelAfterWrites)
            {
                _cts.Cancel();
            }
        }



        private sealed class CancellingWrapper : ISqlBulkCopyWrapper
        {
            private readonly CancellingWrapperFactory _owner;



            public CancellingWrapper(CancellingWrapperFactory owner)
            {
                _owner = owner;
            }



            public string DestinationTableName { get; set; } = string.Empty;

            public int BatchSize { get; set; }

            public int BulkCopyTimeout { get; set; }



            public void AddColumnMapping(string sourceColumn, string destinationColumn)
            {
                // Column mappings don't affect when cancellation is requested.
            }



            public async Task WriteToServerAsync(DbDataReader reader, CancellationToken cancellationToken)
            {
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    // Read every cell, as SqlBulkCopy does: Read() only advances the
                    // index, so this is what runs the per-row getters (#729).
                    for (var i = 0; i < reader.FieldCount; i++)
                    {
                        _ = reader.GetValue(i);
                    }
                }

                _owner.OnWritten(DestinationTableName);
            }



            public void Dispose()
            {
                // Nothing to release.
            }
        }
    }
}
