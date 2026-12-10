using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Wolfgang.Etl.Abstractions;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Wolfgang.Etl.TestKit.Xunit;
using Xunit;
#if NETCOREAPP3_1
using SkippableFactAttribute = Wolfgang.Etl.SqlBulkCopy.Tests.Unit.NetCoreApp31SkippedFactAttribute;
#endif

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

public class SqlBulkCopyLoaderTests
{
    // Microsoft.Data.SqlClient 6.x's SqlPerformanceCounters cctor depends on
    // Windows-only PerformanceCounter and on perf-counter categories that may
    // not exist on every runner. When the cctor throws TypeInitializationException
    // (Linux, locked-down Windows boxes), tests that need a real SqlConnection
    // instance skip rather than fail. Determine this once per process.
    private static readonly Lazy<bool> _sqlConnectionConstructible = new(IsSqlConnectionConstructible, LazyThreadSafetyMode.PublicationOnly);

    // Infrastructure check: which branch runs depends on the runner's
    // Microsoft.Data.SqlClient asset, not on the code under test, so it is the
    // one kind of member the coverage policy lets carry [ExcludeFromCodeCoverage].
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private static bool IsSqlConnectionConstructible()
    {
        try
        {
            using var probe = new Microsoft.Data.SqlClient.SqlConnection("Server=.;Encrypt=True;");
            return true;
        }
        catch (TypeInitializationException)
        {
            return false;
        }
        catch (PlatformNotSupportedException)
        {
            // Microsoft.Data.SqlClient ships lib/ assets for net462, net8.0, net9.0 and
            // netstandard2.0 only. The net5.0-net7.0 legs therefore bind the netstandard2.0
            // asset, whose members throw PlatformNotSupportedException outright rather than
            // failing in the SqlPerformanceCounters cctor. Same situation as the catch above -
            // no real SqlConnection is available - so it skips for the same reason.
            return false;
        }
    }

    private static void SkipUnlessSqlConnectionConstructible()
    {
        Skip.IfNot
        (
            _sqlConnectionConstructible.Value,
            "Microsoft.Data.SqlClient cannot initialize on this runner (SqlPerformanceCounters cctor failed); ctor test covered by environments where SqlConnection is constructible."
        );
    }

    private static SqlBulkCopyLoader<TestRecord> CreateSut(SqlBulkCopyLoaderOptions<TestRecord>? options = null)
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        return new SqlBulkCopyLoader<TestRecord>(factory, timer, logger: null, options: options);
    }



    private static SqlBulkCopyLoader<TestRecord> CreateSut(FakeSqlBulkCopyWrapperFactory factory, SqlBulkCopyLoaderOptions<TestRecord>? options = null)
    {
        var timer = new ManualProgressTimer();
        return new SqlBulkCopyLoader<TestRecord>(factory, timer, logger: null, options: options);
    }



    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }



    private static IReadOnlyList<TestRecord> CreateTestItems(int count)
    {
        return Enumerable.Range(1, count)
            .Select(i => new TestRecord { Id = i, Name = $"Item{i}", Amount = i * 10m })
            .ToList();
    }



    // --- Constructor tests ---

    [Fact]
    public void Constructor_when_connection_is_null_throws_ArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>
        (
            () => new SqlBulkCopyLoader<TestRecord>(null!)
        );
    }



    [SkippableFact]
    public void Constructor_with_connection_only_succeeds_with_closed_connection()
    {
        SkipUnlessSqlConnectionConstructible();

        // A closed SqlConnection is enough to construct — the loader does not
        // open it until LoadAsync runs. Covers the public (SqlConnection)
        // constructor body which integration tests would otherwise be the
        // only callers of.
        using var connection = new Microsoft.Data.SqlClient.SqlConnection("Server=.;Encrypt=True;");

        var sut = new SqlBulkCopyLoader<TestRecord>(connection);

        Assert.Equal(10_000, sut.BatchSize);
    }



    [SkippableFact]
    public void Constructor_with_connection_and_logger_when_logger_is_null_uses_NullLogger()
    {
        SkipUnlessSqlConnectionConstructible();

        // logger is now an optional trailing parameter: null means "no logging"
        // (NullLogger.Instance) rather than an argument error.
        using var connection = new Microsoft.Data.SqlClient.SqlConnection("Server=.;Encrypt=True;");

        var sut = new SqlBulkCopyLoader<TestRecord>(connection, logger: null);

        Assert.NotNull(sut);
    }



    // Kills SqlBulkCopyLoader.cs:121 (object initializer emptied, #414): the
    // SqlBulkCopyOptions passed to the public constructor must reach the wrapper factory.
    [SkippableFact]
    public void Constructor_with_SqlBulkCopyOptions_hands_them_to_the_wrapper_factory()
    {
        SkipUnlessSqlConnectionConstructible();

        using var connection = new Microsoft.Data.SqlClient.SqlConnection("Server=.;Encrypt=True;");

        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            connection,
            Microsoft.Data.SqlClient.SqlBulkCopyOptions.KeepIdentity,
            transaction: null
        );

        var factory = Assert.IsType<SqlBulkCopyWrapperFactory>(sut.WrapperFactory);
        Assert.Equal(Microsoft.Data.SqlClient.SqlBulkCopyOptions.KeepIdentity, factory.Options);
    }



    // Kills SqlBulkCopyLoader.cs:212 ("remove left" of
    // options?.BulkCopyOptions ?? SqlBulkCopyOptions.Default, #414): options set on
    // SqlBulkCopyLoaderOptions must reach the wrapper factory instead of the default.
    [SkippableFact]
    public void Constructor_with_loader_options_hands_their_BulkCopyOptions_to_the_wrapper_factory()
    {
        SkipUnlessSqlConnectionConstructible();

        using var connection = new Microsoft.Data.SqlClient.SqlConnection("Server=.;Encrypt=True;");

        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            connection,
            new SqlBulkCopyLoaderOptions<TestRecord>
            {
                BulkCopyOptions = Microsoft.Data.SqlClient.SqlBulkCopyOptions.TableLock
            }
        );

        var factory = Assert.IsType<SqlBulkCopyWrapperFactory>(sut.WrapperFactory);
        Assert.Equal(Microsoft.Data.SqlClient.SqlBulkCopyOptions.TableLock, factory.Options);
    }



    [SkippableFact]
    public void Constructor_with_connection_only_hands_the_default_SqlBulkCopyOptions_to_the_wrapper_factory()
    {
        SkipUnlessSqlConnectionConstructible();

        using var connection = new Microsoft.Data.SqlClient.SqlConnection("Server=.;Encrypt=True;");

        var sut = new SqlBulkCopyLoader<TestRecord>(connection);

        var factory = Assert.IsType<SqlBulkCopyWrapperFactory>(sut.WrapperFactory);
        Assert.Equal(Microsoft.Data.SqlClient.SqlBulkCopyOptions.Default, factory.Options);
    }



    // Kills SqlBulkCopyLoader.cs:211 ("remove left" of logger ?? NullLogger.Instance, #414):
    // the logger passed to the public constructor must receive the load's log lines. A dry
    // run over an empty source logs without opening the connection.
    [SkippableFact]
    public async Task LoadAsync_when_built_with_connection_and_logger_logs_to_that_logger()
    {
        SkipUnlessSqlConnectionConstructible();

        using var connection = new Microsoft.Data.SqlClient.SqlConnection("Server=.;Encrypt=True;");
        var logger = new RecordingLogger<SqlBulkCopyLoader<TestRecord>>();

        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            connection,
            new SqlBulkCopyLoaderOptions<TestRecord> { IsDryRun = true },
            transaction: null,
            logger
        );

        await sut.LoadAsync(ToAsyncEnumerableAsync(Array.Empty<TestRecord>()));

        Assert.Contains
        (
            logger.Entries,
            e => e.StartsWith("Starting ", StringComparison.Ordinal)
        );
    }



    [Fact]
    public void Constructor_with_connection_and_logger_when_connection_is_null_throws_ArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>
        (
            () => new SqlBulkCopyLoader<TestRecord>
            (
                null!,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<SqlBulkCopyLoader<TestRecord>>.Instance
            )
        );
    }



    [SkippableFact]
    public void Constructor_with_connection_and_logger_succeeds()
    {
        SkipUnlessSqlConnectionConstructible();

        using var connection = new Microsoft.Data.SqlClient.SqlConnection("Server=.;Encrypt=True;");

        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            connection,
            Microsoft.Extensions.Logging.Abstractions.NullLogger<SqlBulkCopyLoader<TestRecord>>.Instance
        );

        Assert.Equal(10_000, sut.BatchSize);
    }



    [Fact]
    public void Constructor_full_when_connection_is_null_throws_ArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>
        (
            () => new SqlBulkCopyLoader<TestRecord>
            (
                null!,
                Microsoft.Data.SqlClient.SqlBulkCopyOptions.Default,
                transaction: null
            )
        );
    }



    [SkippableFact]
    public void Constructor_full_succeeds_without_logger()
    {
        SkipUnlessSqlConnectionConstructible();

        using var connection = new Microsoft.Data.SqlClient.SqlConnection("Server=.;Encrypt=True;");

        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            connection,
            Microsoft.Data.SqlClient.SqlBulkCopyOptions.Default,
            transaction: null
        );

        Assert.Equal(10_000, sut.BatchSize);
    }



    [SkippableFact]
    public void Constructor_full_succeeds_with_logger()
    {
        SkipUnlessSqlConnectionConstructible();

        using var connection = new Microsoft.Data.SqlClient.SqlConnection("Server=.;Encrypt=True;");

        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            connection,
            Microsoft.Data.SqlClient.SqlBulkCopyOptions.Default,
            transaction: null,
            Microsoft.Extensions.Logging.Abstractions.NullLogger<SqlBulkCopyLoader<TestRecord>>.Instance
        );

        Assert.Equal(10_000, sut.BatchSize);
    }



    // --- Property tests ---

    [Fact]
    public void BatchSize_default_is_10000()
    {
        var sut = CreateSut();

        Assert.Equal(10_000, sut.BatchSize);
    }



#pragma warning disable CS0618 // these facts exercise the deprecated setters themselves; they retire with them
    [Fact]
    public void BatchSize_when_set_to_valid_value_updates()
    {
        var sut = CreateSut();

        sut.BatchSize = 500;

        Assert.Equal(500, sut.BatchSize);
    }



    [Fact]
    public void BatchSize_when_set_to_one_is_accepted()
    {
        // 1 is the inclusive minimum — the exact boundary the `value < 1` guard
        // hinges on. Setting it must NOT throw and must round-trip. (Pins the
        // boundary so a `< 1` -> `<= 1` mutation, which would reject 1, is caught.)
        var sut = CreateSut();

        sut.BatchSize = 1;

        Assert.Equal(1, sut.BatchSize);
    }



    [Fact]
    public void BatchSize_when_set_to_zero_throws_ArgumentOutOfRangeException()
    {
        var sut = CreateSut();

        Assert.Throws<ArgumentOutOfRangeException>
        (
            () => sut.BatchSize = 0
        );
    }



    [Fact]
    public void BatchSize_when_set_to_negative_throws_ArgumentOutOfRangeException()
    {
        var sut = CreateSut();

        Assert.Throws<ArgumentOutOfRangeException>
        (
            () => sut.BatchSize = -1
        );
    }



    [Fact]
    public void BulkCopyTimeout_default_is_30()
    {
        var sut = CreateSut();

        Assert.Equal(30, sut.BulkCopyTimeout);
    }



    [Fact]
    public void BulkCopyTimeout_when_set_to_zero_succeeds()
    {
        var sut = CreateSut();

        sut.BulkCopyTimeout = 0;

        Assert.Equal(0, sut.BulkCopyTimeout);
    }



    [Fact]
    public void BulkCopyTimeout_when_set_to_negative_throws_ArgumentOutOfRangeException()
    {
        var sut = CreateSut();

        Assert.Throws<ArgumentOutOfRangeException>
        (
            () => sut.BulkCopyTimeout = -1
        );
    }
#pragma warning restore CS0618



    // --- Loading behavior tests ---

    [Fact]
    public async Task LoadAsync_writes_all_items_in_single_batch()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory);
        var items = CreateTestItems(5);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Single(factory.CreatedWrappers);
        Assert.Equal(5, factory.CreatedWrappers[0].BatchRowCounts[0]);
    }



    [Fact]
    public async Task LoadAsync_when_items_exceed_BatchSize_creates_multiple_batches()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory, new SqlBulkCopyLoaderOptions<TestRecord> { BatchSize = 3 });
        var items = CreateTestItems(7);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        // 7 items / batch size 3 = 3 batches (3+3+1)
        // Each batch creates a wrapper for main table
        Assert.Equal(3, factory.CreatedWrappers.Count);
        Assert.Equal(3, factory.CreatedWrappers[0].BatchRowCounts[0]);
        Assert.Equal(3, factory.CreatedWrappers[1].BatchRowCounts[0]);
        Assert.Equal(1, factory.CreatedWrappers[2].BatchRowCounts[0]);
    }



    [Fact]
    public async Task LoadAsync_when_item_count_is_exact_multiple_of_BatchSize_writes_no_empty_final_batch()
    {
#pragma warning disable S125 // narrative describes what the test pins, not commented-out code
        // 6 items / batch size 3 = exactly 2 full batches; the final `batch.Count`
        // is 0, so the trailing `if (batch.Count > 0)` flush must NOT run. Only a
        // non-zero-count test (like the 3+3+1 case above) can't distinguish
        // `> 0` from `>= 0` — a `>= 0` mutation would append a third, empty batch.
#pragma warning restore S125
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory, new SqlBulkCopyLoaderOptions<TestRecord> { BatchSize = 3 });
        var items = CreateTestItems(6);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal(2, factory.CreatedWrappers.Count);
        Assert.Equal(3, factory.CreatedWrappers[0].BatchRowCounts[0]);
        Assert.Equal(3, factory.CreatedWrappers[1].BatchRowCounts[0]);
    }



    [Fact]
    public async Task LoadAsync_sets_column_mappings_on_wrapper()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory);
        var items = CreateTestItems(1);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        var wrapper = factory.CreatedWrappers[0];
        Assert.Contains(wrapper.ColumnMappings, m => string.Equals(m.Source, "Id", StringComparison.Ordinal) && string.Equals(m.Destination, "Id", StringComparison.Ordinal));
        Assert.Contains(wrapper.ColumnMappings, m => string.Equals(m.Source, "FullName", StringComparison.Ordinal) && string.Equals(m.Destination, "FullName", StringComparison.Ordinal));
        Assert.Contains(wrapper.ColumnMappings, m => string.Equals(m.Source, "Amount", StringComparison.Ordinal) && string.Equals(m.Destination, "Amount", StringComparison.Ordinal));
    }



    [Fact]
    public async Task LoadAsync_sets_destination_table_name_on_wrapper()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory);
        var items = CreateTestItems(1);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal("[dbo].[TestRecords]", factory.CreatedWrappers[0].DestinationTableName);
    }



    [Fact]
    public async Task LoadAsync_when_DestinationTableName_override_uses_override()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory, new SqlBulkCopyLoaderOptions<TestRecord> { DestinationTableName = "CustomTable", DestinationSchemaName = "custom" });
        var items = CreateTestItems(1);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal("[custom].[CustomTable]", factory.CreatedWrappers[0].DestinationTableName);
    }



    [Fact]
    public async Task LoadAsync_with_empty_source_does_not_write()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory);

        await sut.LoadAsync(ToAsyncEnumerableAsync(Array.Empty<TestRecord>()));

        Assert.Empty(factory.CreatedWrappers);
    }



    [Fact]
    public async Task LoadAsync_when_a_batch_write_fails_CurrentItemCount_excludes_the_failed_batch()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory { FailOnWriteNumber = 2 };
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            new ManualProgressTimer(),
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord> { BatchSize = 3 }
        );

        await Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(10)))
        );

        // Batch 1 (3 items) was written; batch 2 failed, so its items must not be counted
        // (a caller resuming with SkipItemCount would otherwise skip rows never written).
        Assert.Equal(3, sut.CurrentItemCount);
    }



    [Fact]
    public async Task LoadAsync_increments_CurrentItemCount()
    {
        var sut = CreateSut();
        var items = CreateTestItems(5);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal(5, sut.CurrentItemCount);
    }



    // --- Validation tests ---

    [Fact]
    public async Task LoadAsync_when_validation_enabled_skips_invalid_items()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ValidatableRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ValidatableRecord>
            {
                EnableDataValidation = true,
                ValidationFailureBehavior = ValidationFailureBehavior.Skip
            }
        );

        var items = new[]
        {
            new ValidatableRecord { Id = 1, Name = "Valid", Quantity = 5 },
            new ValidatableRecord { Id = 2, Name = "", Quantity = 5 },     // Required fails
            new ValidatableRecord { Id = 3, Name = "Valid", Quantity = 5000 } // Range fails
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal(1, sut.CurrentItemCount);
        Assert.Equal(2, sut.CurrentSkippedItemCount);
    }



    [Fact]
    public async Task LoadAsync_when_validation_enabled_invokes_callback()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var capturedErrors = new List<ICollection<ValidationResult>>();
        var sut = new SqlBulkCopyLoader<ValidatableRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ValidatableRecord>
            {
                EnableDataValidation = true,
                ValidationFailureBehavior = ValidationFailureBehavior.Skip,
                OnValidationFailed = (_, errors) => capturedErrors.Add(errors)
            }
        );

        var items = new[]
        {
            new ValidatableRecord { Id = 1, Name = "", Quantity = 5 } // Required fails
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Single(capturedErrors);
        Assert.NotEmpty(capturedErrors[0]);
    }



    // --- Nested-child validation tests (Issue #27) ---

    [Fact]
    public async Task LoadAsync_when_validation_enabled_skips_invalid_nested_children()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ParentWithValidatableChildren>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentWithValidatableChildren>
            {
                EnableDataValidation = true,
                ValidationFailureBehavior = ValidationFailureBehavior.Skip
            }
        );

        var items = new[]
        {
            new ParentWithValidatableChildren
            {
                Id = 1,
                Children =
                [
                    new ValidatableChild { Id = 10, Name = "ok",          Quantity = 5 },
                    new ValidatableChild { Id = 11, Name = "",            Quantity = 5 },   // Required fails
                    new ValidatableChild { Id = 12, Name = "out-of-range", Quantity = 9000 } // Range fails
                ]
            }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        // The child-table wrapper(s) should have received only the 1 valid child.
        // Wrappers are created lazily — find the one writing to the Children table.
        var childWrapper = factory.CreatedWrappers.Single
        (
            w => string.Equals(w.DestinationTableName, "[Children]", StringComparison.Ordinal)
        );
        Assert.Equal(1, childWrapper.BatchRowCounts.Sum());
    }



    [Fact]
    public async Task LoadAsync_when_validation_enabled_invokes_OnNestedValidationFailed_for_invalid_children()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var capturedChildren = new List<object>();
        var capturedErrorCounts = new List<int>();
        var sut = new SqlBulkCopyLoader<ParentWithValidatableChildren>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentWithValidatableChildren>
            {
                EnableDataValidation = true,
                ValidationFailureBehavior = ValidationFailureBehavior.Skip,
                OnNestedValidationFailed = (child, errors) =>
                {
                    capturedChildren.Add(child);
                    capturedErrorCounts.Add(errors.Count);
                }
            }
        );

        var items = new[]
        {
            new ParentWithValidatableChildren
            {
                Id = 1,
                Children =
                [
                    new ValidatableChild { Id = 10, Name = "ok",   Quantity = 5 },
                    new ValidatableChild { Id = 11, Name = "",     Quantity = 5 },   // Required fails
                    new ValidatableChild { Id = 12, Name = "also", Quantity = 9000 } // Range fails
                ]
            }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal(2, capturedChildren.Count);
        Assert.Contains(capturedChildren, c => ((ValidatableChild)c).Id == 11);
        Assert.Contains(capturedChildren, c => ((ValidatableChild)c).Id == 12);
        Assert.All(capturedErrorCounts, count => Assert.True(count >= 1));
    }



    [Fact]
    public async Task LoadAsync_when_validation_enabled_validates_grandchildren_recursively()
    {
        // Two levels deep: parent → child → grandchild. The grandchild has its
        // own [Required] Label; an empty Label must be dropped from the
        // grandchild table without affecting the parent or its valid child.
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ParentWithValidatableChildren>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentWithValidatableChildren>
            {
                EnableDataValidation = true,
                ValidationFailureBehavior = ValidationFailureBehavior.Skip
            }
        );

        var items = new[]
        {
            new ParentWithValidatableChildren
            {
                Id = 1,
                Children =
                [
                    new ValidatableChild
                    {
                        Id = 10,
                        Name = "ok",
                        Quantity = 5,
                        Grandchildren =
                        [
                            new ValidatableGrandchild { Id = 100, Label = "ok" },
                            new ValidatableGrandchild { Id = 101, Label = "" } // Required fails
                        ]
                    }
                ]
            }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        var grandchildWrapper = factory.CreatedWrappers.Single
        (
            w => string.Equals(w.DestinationTableName, "[Grandchildren]", StringComparison.Ordinal)
        );
        Assert.Equal(1, grandchildWrapper.BatchRowCounts.Sum());
    }



    [Fact]
    public async Task LoadAsync_when_validation_enabled_and_Throw_rejects_invalid_child_before_any_parent_is_written()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ParentWithValidatableChildren>
        (
            factory,
            new ManualProgressTimer(),
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentWithValidatableChildren>
            {
                EnableDataValidation = true
            }
        );

        var items = new[]
        {
            new ParentWithValidatableChildren
            {
                Id = 1,
                Children = [new ValidatableChild { Id = 10, Name = "ok", Quantity = 5 }]
            },
            new ParentWithValidatableChildren
            {
                Id = 2,
                Children = [new ValidatableChild { Id = 20, Name = "", Quantity = 5 }] // Required fails
            }
        };

        await Assert.ThrowsAsync<SqlBulkCopyValidationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items))
        );

        // Both parents share one batch, so nothing may have been sent when the child fails.
        Assert.Equal(0, factory.CreatedWrappers.Sum(w => w.BatchRowCounts.Sum()));
    }



    [Fact]
    public async Task LoadAsync_when_validation_enabled_and_Throw_rejects_invalid_grandchild_before_any_write()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ParentWithValidatableChildren>
        (
            factory,
            new ManualProgressTimer(),
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentWithValidatableChildren>
            {
                EnableDataValidation = true
            }
        );

        var items = new[]
        {
            new ParentWithValidatableChildren
            {
                Id = 1,
                Children =
                [
                    new ValidatableChild
                    {
                        Id = 10,
                        Name = "ok",
                        Quantity = 5,
                        Grandchildren = [new ValidatableGrandchild { Id = 100, Label = "" }] // Required fails
                    }
                ]
            }
        };

        await Assert.ThrowsAsync<SqlBulkCopyValidationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items))
        );

        Assert.Equal(0, factory.CreatedWrappers.Sum(w => w.BatchRowCounts.Sum()));
    }



    [Fact]
    public async Task LoadAsync_when_validation_enabled_and_Throw_rejects_null_child_before_any_write()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ParentWithValidatableChildren>
        (
            factory,
            new ManualProgressTimer(),
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentWithValidatableChildren>
            {
                EnableDataValidation = true
            }
        );

        var items = new[]
        {
            new ParentWithValidatableChildren
            {
                Id = 1,
                Children = [null!]
            }
        };

        var ex = await Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items))
        );

        Assert.Contains("Children", ex.Message, StringComparison.Ordinal);
        Assert.Equal(0, factory.CreatedWrappers.Sum(w => w.BatchRowCounts.Sum()));
    }



    [Fact]
    public async Task LoadAsync_when_validation_disabled_does_not_skip_invalid_nested_children()
    {
        // Sanity: with EnableDataValidation = false, invalid children are
        // still written. This is the existing default behavior.
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ParentWithValidatableChildren>(factory, timer, logger: null);

        var items = new[]
        {
            new ParentWithValidatableChildren
            {
                Id = 1,
                Children =
                [
                    new ValidatableChild { Id = 10, Name = "ok", Quantity = 5 },
                    new ValidatableChild { Id = 11, Name = "",   Quantity = 5 }
                ]
            }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        var childWrapper = factory.CreatedWrappers.Single
        (
            w => string.Equals(w.DestinationTableName, "[Children]", StringComparison.Ordinal)
        );
        Assert.Equal(2, childWrapper.BatchRowCounts.Sum());
    }



    // --- ValidationFailureBehavior.Throw (default) tests ---

    [Fact]
    public async Task LoadAsync_when_validation_enabled_default_behavior_throws_SqlBulkCopyValidationException_for_root()
    {
        // Default ValidationFailureBehavior is Throw. A failing root item
        // should raise SqlBulkCopyValidationException carrying the item
        // and its ValidationResults.
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ValidatableRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ValidatableRecord>
            {
                EnableDataValidation = true
                // ValidationFailureBehavior left at default (Throw)
            }
        );

        var items = new[]
        {
            new ValidatableRecord { Id = 1, Name = "", Quantity = 5 } // Required fails
        };

        var ex = await Assert.ThrowsAsync<SqlBulkCopyValidationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items))
        );

        var failing = Assert.IsType<ValidatableRecord>(ex.Item);
        Assert.Equal(1, failing.Id);
        Assert.NotEmpty(ex.ValidationResults);
    }



    [Fact]
    public async Task LoadAsync_when_validation_enabled_default_behavior_invokes_OnValidationFailed_before_throwing()
    {
        // The OnValidationFailed callback must fire before the throw so a
        // single hook can log / inspect the failure regardless of mode.
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var capturedBeforeThrow = false;
        var sut = new SqlBulkCopyLoader<ValidatableRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ValidatableRecord>
            {
                EnableDataValidation = true,
                OnValidationFailed = (_, _) => capturedBeforeThrow = true
            }
        );

        var items = new[]
        {
            new ValidatableRecord { Id = 1, Name = "", Quantity = 5 }
        };

        await Assert.ThrowsAsync<SqlBulkCopyValidationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items))
        );

        Assert.True(capturedBeforeThrow);
    }



    [Fact]
    public async Task LoadAsync_when_validation_enabled_default_behavior_throws_SqlBulkCopyValidationException_for_nested_child()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ParentWithValidatableChildren>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentWithValidatableChildren>
            {
                EnableDataValidation = true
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

        var ex = await Assert.ThrowsAsync<SqlBulkCopyValidationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items))
        );

        var failing = Assert.IsType<ValidatableChild>(ex.Item);
        Assert.Equal(10, failing.Id);
        Assert.NotEmpty(ex.ValidationResults);
    }



    // --- Nested table tests ---

    [Fact]
    public async Task LoadAsync_writes_nested_table_items()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ParentRecord>(factory, timer, logger: null);

        var items = new[]
        {
            new ParentRecord
            {
                ParentId = 1,
                Name = "Parent1",
                Children = new List<ChildRecord>
                {
                    new ChildRecord { ChildId = 10, Description = "Child10" },
                    new ChildRecord { ChildId = 11, Description = "Child11" }
                }
            }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        // Should create 2 wrappers: one for parent table, one for child table
        Assert.Equal(2, factory.CreatedWrappers.Count);

        // Parent wrapper
        Assert.Equal("[ParentRecords]", factory.CreatedWrappers[0].DestinationTableName);
        Assert.Equal(1, factory.CreatedWrappers[0].BatchRowCounts[0]);

        // Child wrapper
        Assert.Equal("[ChildRecords]", factory.CreatedWrappers[1].DestinationTableName);
        Assert.Equal(2, factory.CreatedWrappers[1].BatchRowCounts[0]);
    }



    // --- SkipItemCount + Validation interaction tests ---

    [Fact]
    public async Task LoadAsync_when_SkipItemCount_set_with_validation_skips_correctly()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ValidatableRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ValidatableRecord>
            {
                SkipItemCount = 1,
                EnableDataValidation = true,
                ValidationFailureBehavior = ValidationFailureBehavior.Skip
            }
        );

        var items = new[]
        {
            new ValidatableRecord { Id = 1, Name = "Skipped", Quantity = 5 },
            new ValidatableRecord { Id = 2, Name = "", Quantity = 5 },       // invalid
            new ValidatableRecord { Id = 3, Name = "Valid", Quantity = 5 }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        // 1 skipped by SkipItemCount, 1 skipped by validation, 1 loaded
        Assert.Equal(1, sut.CurrentItemCount);
        Assert.Equal(2, sut.CurrentSkippedItemCount);
        Assert.Equal(new object?[] { 3, "Valid", 5 }, Assert.Single(Assert.Single(factory.CreatedWrappers).Rows));
    }



    // --- PreAction / PostAction SQL orchestration tests (via FakeSqlCommandExecutor) ---

    [Fact]
    public async Task LoadAsync_when_PreAction_is_DeleteAllRecords_issues_DELETE_FROM_command()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var executor = new FakeSqlCommandExecutor();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            timer,
            executor,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord>
            {
                PreAction = PreAction.DeleteAllRecords
            }
        );

        await sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)));

        var cmd = Assert.Single(executor.ExecutedCommands);
        Assert.Equal("DELETE FROM [dbo].[TestRecords]", cmd.CommandText);
    }



    [Fact]
    public async Task LoadAsync_when_PreAction_is_TruncateTable_issues_TRUNCATE_TABLE_command()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var executor = new FakeSqlCommandExecutor();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            timer,
            executor,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord>
            {
                PreAction = PreAction.TruncateTable
            }
        );

        await sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)));

        var cmd = Assert.Single(executor.ExecutedCommands);
        Assert.Equal("TRUNCATE TABLE [dbo].[TestRecords]", cmd.CommandText);
    }



    [Fact]
    public async Task LoadAsync_when_PreAction_is_None_executor_is_not_called()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var executor = new FakeSqlCommandExecutor();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>(factory, timer, executor, logger: null);
        // PreAction stays at default (None)

        await sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)));

        Assert.Empty(executor.ExecutedCommands);
    }



    [Fact]
    public async Task LoadAsync_when_PreAction_command_uses_configured_BulkCopyTimeout()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var executor = new FakeSqlCommandExecutor();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            timer,
            executor,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord>
            {
                PreAction = PreAction.DeleteAllRecords,
                BulkCopyTimeout = 120
            }
        );

        await sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)));

        Assert.Equal(120, executor.ExecutedCommands[0].CommandTimeout);
    }



    [Fact]
    public async Task LoadAsync_when_PreAction_is_DeleteAllRecords_without_executor_throws_InvalidOperationException()
    {
        // Internal test ctor without an ISqlCommandExecutor + a SQL-issuing
        // PreAction = clear configuration error rather than NRE.
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord>
            {
                PreAction = PreAction.DeleteAllRecords
            }
        );

        var ex = await Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)))
        );

        Assert.Contains("SqlConnection", ex.Message, StringComparison.Ordinal);
    }



    // --- ValidateActionConfiguration tests ---

    [Fact]
    public Task LoadAsync_when_PreAction_CustomAction_without_delegate_throws()
    {
        var sut = CreateSut(new SqlBulkCopyLoaderOptions<TestRecord> { PreAction = PreAction.CustomAction });

        return Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)))
        );
    }



    [Fact]
    public Task LoadAsync_when_PostAction_CustomAction_without_delegate_throws()
    {
        var sut = CreateSut(new SqlBulkCopyLoaderOptions<TestRecord> { PostAction = PostAction.CustomAction });

        return Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)))
        );
    }



    // --- EnsureConnectionAvailable tests ---

    [Fact]
    public Task LoadAsync_when_PreAction_DeleteAllRecords_without_connection_throws()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord>
            {
                PreAction = PreAction.DeleteAllRecords
            }
        );

        return Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)))
        );
    }



    [Fact]
    public Task LoadAsync_when_PreAction_TruncateTable_without_connection_throws()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord>
            {
                PreAction = PreAction.TruncateTable
            }
        );

        return Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)))
        );
    }



    // Inert custom actions for the two *_CustomAction_without_connection_throws
    // tests: the loader rejects the configuration before it would invoke them.
    private static Task NoOpPreLoadActionAsync(PreLoadActionParameters _) => Task.CompletedTask;



    private static Task NoOpPostLoadActionAsync(PostLoadActionParameters _) => Task.CompletedTask;



    [Fact]
    public void NoOp_custom_actions_return_the_completed_task()
    {
        // Proves the InvalidOperationException those tests expect can only come
        // from the loader's missing-connection guard, never from the action.
        Assert.Same(Task.CompletedTask, NoOpPreLoadActionAsync(null!));
        Assert.Same(Task.CompletedTask, NoOpPostLoadActionAsync(null!));
    }



    [Fact]
    public Task LoadAsync_when_PreAction_CustomAction_without_connection_throws()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord>
            {
                PreAction = PreAction.CustomAction,
                PreLoadCustomAction = NoOpPreLoadActionAsync
            }
        );

        return Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)))
        );
    }



    [Fact]
    public Task LoadAsync_when_PostAction_CustomAction_without_connection_throws()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord>
            {
                PostAction = PostAction.CustomAction,
                PostLoadCustomAction = NoOpPostLoadActionAsync
            }
        );

        return Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)))
        );
    }



    // --- MaximumItemCount tests ---

    [Fact]
    public async Task LoadAsync_stops_at_MaximumItemCount()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory, new SqlBulkCopyLoaderOptions<TestRecord> { MaximumItemCount = 3 });
        var items = CreateTestItems(10);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal(3, sut.CurrentItemCount);
    }



    [Fact]
    public async Task LoadAsync_when_MaximumItemCount_reached_does_not_pull_another_item_from_source()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory, new SqlBulkCopyLoaderOptions<TestRecord> { MaximumItemCount = 3 });
        var pulled = 0;

        var source = CreateTestItems(10).Select(item =>
        {
            pulled++;
            return item;
        });

        await sut.LoadAsync(ToAsyncEnumerableAsync(source));

        Assert.Equal(3, pulled);
        Assert.Equal(3, sut.CurrentItemCount);
    }



    [Fact]
    public async Task LoadAsync_when_MaximumItemCount_reached_with_SkipItemCount_pulls_exactly_skip_plus_maximum()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut
        (
            factory,
            new SqlBulkCopyLoaderOptions<TestRecord> { SkipItemCount = 2, MaximumItemCount = 3 }
        );
        var pulled = 0;

        var source = CreateTestItems(10).Select(item =>
        {
            pulled++;
            return item;
        });

        await sut.LoadAsync(ToAsyncEnumerableAsync(source));

        Assert.Equal(5, pulled);
        Assert.Equal(3, sut.CurrentItemCount);
    }



    [Fact]
    public async Task LoadAsync_when_source_contains_null_root_item_throws_InvalidOperationException()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory);
        var items = new TestRecord[] { null! };

        await Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items))
        );
    }



    [Fact]
    public async Task LoadAsync_when_nested_collection_contains_null_element_throws_naming_the_property()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<ParentRecord>(factory, new ManualProgressTimer(), logger: null);
        var items = new[]
        {
            new ParentRecord
            {
                ParentId = 1,
                Name = "P",
                Children = new List<ChildRecord> { null! }
            }
        };

        var ex = await Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items))
        );

        Assert.Contains("Children", ex.Message);
    }



    // --- SkipItemCount tests ---

    [Fact]
    public async Task LoadAsync_skips_items_up_to_SkipItemCount()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory, new SqlBulkCopyLoaderOptions<TestRecord> { SkipItemCount = 3 });
        var items = CreateTestItems(5);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal(2, sut.CurrentItemCount);
        Assert.Equal(3, sut.CurrentSkippedItemCount);
    }



    // --- BulkCopyTimeout propagation ---

    [Fact]
    public async Task LoadAsync_sets_BulkCopyTimeout_on_wrapper()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = CreateSut(factory, new SqlBulkCopyLoaderOptions<TestRecord> { BulkCopyTimeout = 120 });
        var items = CreateTestItems(1);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal(120, factory.CreatedWrappers[0].BulkCopyTimeout);
    }



    // --- Progress report ---

    [Fact]
    public async Task LoadAsync_with_progress_reports_batch_count()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<TestRecord>
            {
                BatchSize = 2
            }
        );
        var items = CreateTestItems(5);
        SqlBulkCopyReport? captured = null;
        var progress = new SynchronousProgress<SqlBulkCopyReport>(r => captured = r);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items), progress);

        Assert.NotNull(captured);
#pragma warning disable S8969 // multi-TFM: Assert.NotNull's [MemberNotNullWhen] not honored by older-TFM analyzer path
        Assert.Equal(5, captured!.CurrentItemCount);
        Assert.Equal(3, captured.BatchCount); // 5 items at BatchSize 2 -> 2 + 2 + 1
#pragma warning restore S8969
    }



    // --- CreateProgressTimer fallback path test ---

    [Fact]
    public async Task LoadAsync_with_progress_when_no_timer_injected_uses_base_timer()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<TestRecord>(factory, logger: null, timer: null);
        var captured = new List<SqlBulkCopyReport>();
        var progress = new SynchronousProgress<SqlBulkCopyReport>(captured.Add);

        await sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(3)), progress);

        // The fact that LoadAsync completed without throwing means
        // base.CreateProgressTimer(progress) was successfully invoked
        // and the resulting SystemProgressTimer was started and stopped.
        Assert.Equal(3, sut.CurrentItemCount);
    }



    [Fact]
    public async Task LoadAsync_called_twice_with_different_progress_reports_only_to_the_current_progress()
    {
        // Reusing a single loader across LoadAsync calls must route timer ticks to the
        // CURRENT call's IProgress: the first call's handler has to be detached, not left
        // on the timer next to the second one. Observed through behaviour - ticks fired
        // during the second call must not reach the first IProgress.
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ReusableManualProgressTimer();
        var sut = new SqlBulkCopyLoader<TestRecord>(factory, timer, logger: null);

        var reportsToA = 0;
        var reportsToB = 0;
        var progressA = new SynchronousProgress<SqlBulkCopyReport>(_ => reportsToA++);
        var progressB = new SynchronousProgress<SqlBulkCopyReport>(_ => reportsToB++);

        await sut.LoadAsync(FiringSourceAsync(timer, CreateTestItems(3)), progressA);
        var reportsToAAfterFirstCall = reportsToA;

        await sut.LoadAsync(FiringSourceAsync(timer, CreateTestItems(3)), progressB);

        Assert.True(reportsToAAfterFirstCall >= 3, $"first call saw {reportsToAAfterFirstCall} report(s)");
        Assert.Equal(reportsToAAfterFirstCall, reportsToA);
        Assert.True(reportsToB >= 3, $"second call saw {reportsToB} report(s)");
    }



    // Fires the timer once per item while the loader is enumerating, so a tick lands
    // inside the LoadAsync call that owns the current Elapsed handler.
    private static async IAsyncEnumerable<TestRecord> FiringSourceAsync
    (
        ReusableManualProgressTimer timer,
        IEnumerable<TestRecord> items
    )
    {
        foreach (var item in items)
        {
            timer.Fire();
            yield return item;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }



    // TestKit's ManualProgressTimer is sealed and throws from Fire() once disposed, and
    // LoadAsync disposes its timer, so it cannot be fired during a second call on the
    // same loader. This one ignores Dispose so the reuse path can be driven.
    private sealed class ReusableManualProgressTimer : IProgressTimer
    {
        public event Action? Elapsed;

        public void Fire() => Elapsed?.Invoke();

        // Interface obligations only: the loader never starts or stops an injected timer
        // (measured: neither is called during LoadAsync), and the test drives ticks through
        // Fire(), so these bodies are unreachable here.
        [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
        public void Start(int intervalMilliseconds)
        {
        }

        [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
        public void StopTimer()
        {
        }

        public void Dispose()
        {
            // Deliberately reusable across LoadAsync calls.
        }
    }



    // --- Invalid enum value tests ---

    [Fact]
    public Task LoadAsync_when_PreAction_is_invalid_enum_value_throws()
    {
        var sut = CreateSut(new SqlBulkCopyLoaderOptions<TestRecord> { PreAction = (PreAction)999 });

        return Assert.ThrowsAsync<ArgumentOutOfRangeException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)))
        );
    }



    [Fact]
    public Task LoadAsync_when_PostAction_is_invalid_enum_value_throws()
    {
        var sut = CreateSut(new SqlBulkCopyLoaderOptions<TestRecord> { PostAction = (PostAction)999 });

        return Assert.ThrowsAsync<ArgumentOutOfRangeException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)))
        );
    }



    [Fact]
    public async Task LoadAsync_when_PreAction_DeleteAllRecords_with_NotMapped_type_throws()
    {
        // An executor is supplied so the throw can only come from the not-mapped check,
        // not from a missing executor or QualifiedTableName; the message pins which (#732).
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var executor = new FakeSqlCommandExecutor();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<NotMappedWithChildrenRecord>
        (
            factory,
            timer,
            executor,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<NotMappedWithChildrenRecord>
            {
                PreAction = PreAction.DeleteAllRecords
            }
        );

        var items = new[]
        {
            new NotMappedWithChildrenRecord { Id = 1 }
        };

        var ex = await Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items))
        );

        Assert.Equal("PreAction is DeleteAllRecords but the type is not mapped to a table.", ex.Message);
        Assert.Empty(executor.ExecutedCommands);
    }



    [Fact]
    public async Task LoadAsync_when_PreAction_TruncateTable_with_NotMapped_type_throws()
    {
        // An executor is supplied so the throw can only come from the not-mapped check,
        // not from a missing executor or QualifiedTableName; the message pins which (#732).
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var executor = new FakeSqlCommandExecutor();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<NotMappedWithChildrenRecord>
        (
            factory,
            timer,
            executor,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<NotMappedWithChildrenRecord>
            {
                PreAction = PreAction.TruncateTable
            }
        );

        var items = new[]
        {
            new NotMappedWithChildrenRecord { Id = 1 }
        };

        var ex = await Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(items))
        );

        Assert.Equal("PreAction is TruncateTable but the type is not mapped to a table.", ex.Message);
        Assert.Empty(executor.ExecutedCommands);
    }



    // --- EnableDataValidation false path ---

    [Fact]
    public async Task LoadAsync_when_validation_disabled_loads_all_items()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ValidatableRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ValidatableRecord>
            {
                EnableDataValidation = false
            }
        );

        var items = new[]
        {
            new ValidatableRecord { Id = 1, Name = "", Quantity = 5000 } // would fail validation
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        Assert.Equal(1, sut.CurrentItemCount);
        Assert.Equal(0, sut.CurrentSkippedItemCount);
    }



    // --- Report tests ---

    [Fact]
    public void SqlBulkCopyReport_stores_values_correctly()
    {
        var report = new SqlBulkCopyReport(100, 5, 3);

        Assert.Equal(100, report.CurrentItemCount);
        Assert.Equal(5, report.CurrentSkippedItemCount);
        Assert.Equal(3, report.BatchCount);
    }



    // --- Deep nesting tests ---

    [Fact]
    public async Task LoadAsync_recurses_into_grandchild_collections()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<GrandparentRecord>(factory, timer, logger: null);

        var items = new[]
        {
            new GrandparentRecord
            {
                GrandparentId = 1,
                Children = new List<IntermediateRecord>
                {
                    new IntermediateRecord
                    {
                        IntermediateId = 10,
                        Grandchildren = new List<GrandchildRecord>
                        {
                            new GrandchildRecord { GrandchildId = 100, Note = "g1" },
                            new GrandchildRecord { GrandchildId = 101, Note = "g2" }
                        }
                    }
                }
            }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        // 3 wrappers expected: grandparent table, intermediate table, grandchild table
        Assert.Equal(3, factory.CreatedWrappers.Count);
        Assert.Equal("[GrandparentRecords]", factory.CreatedWrappers[0].DestinationTableName);
        Assert.Equal("[IntermediateRecords]", factory.CreatedWrappers[1].DestinationTableName);
        Assert.Equal("[GrandchildRecords]", factory.CreatedWrappers[2].DestinationTableName);
        Assert.Equal(2, factory.CreatedWrappers[2].BatchRowCounts[0]);
    }



    [Fact]
    public async Task LoadAsync_enforces_BatchSize_for_nested_tables()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ParentRecord>
        (
            factory,
            timer,
            logger: null,
            options: new SqlBulkCopyLoaderOptions<ParentRecord>
            {
                BatchSize = 3
            }
        );

        // Single parent with 7 children — should produce 3 nested batches (3+3+1)
        var items = new[]
        {
            new ParentRecord
            {
                ParentId = 1,
                Name = "P",
                Children = Enumerable.Range(1, 7)
                    .Select(i => new ChildRecord { ChildId = i, Description = $"C{i}" })
                    .ToList()
            }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        // 1 parent wrapper + 3 child wrappers
        Assert.Equal(4, factory.CreatedWrappers.Count);
        Assert.Equal(1, factory.CreatedWrappers[0].BatchRowCounts[0]);    // parent
        Assert.Equal(3, factory.CreatedWrappers[1].BatchRowCounts[0]);    // child chunk 1
        Assert.Equal(3, factory.CreatedWrappers[2].BatchRowCounts[0]);    // child chunk 2
        Assert.Equal(1, factory.CreatedWrappers[3].BatchRowCounts[0]);    // child chunk 3 (remainder)
    }



    [Fact]
    public async Task LoadAsync_BatchCount_includes_nested_writes()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var timer = new ManualProgressTimer();
        var sut = new SqlBulkCopyLoader<ParentRecord>(factory, timer, logger: null);

        var items = new[]
        {
            new ParentRecord
            {
                ParentId = 1,
                Name = "P",
                Children = new List<ChildRecord>
                {
                    new ChildRecord { ChildId = 10, Description = "C" }
                }
            }
        };

        SqlBulkCopyReport? captured = null;
        var progress = new SynchronousProgress<SqlBulkCopyReport>(r => captured = r);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items), progress);

        // 1 parent batch + 1 nested child batch = 2
        Assert.NotNull(captured);
#pragma warning disable S8969 // multi-TFM: Assert.NotNull's [MemberNotNullWhen] not honored by older-TFM analyzer path
        Assert.Equal(2, captured!.BatchCount);
#pragma warning restore S8969
    }
}
