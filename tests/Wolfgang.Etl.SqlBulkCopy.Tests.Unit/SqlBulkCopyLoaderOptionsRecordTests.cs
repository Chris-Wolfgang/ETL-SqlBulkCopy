using System;
using System.Threading;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Wolfgang.Etl.Abstractions;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Xunit;
#if NETCOREAPP3_1
using SkippableFactAttribute = Wolfgang.Etl.SqlBulkCopy.Tests.Unit.NetCoreApp31SkippedFactAttribute;
#endif

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// <see cref="SqlBulkCopyLoaderOptions{TRecord}"/> derives from the Abstractions base record (ADR-0009):
/// the shared and the loader's own settings are configured on the record and applied by the constructor.
/// </summary>
public class SqlBulkCopyLoaderOptionsRecordTests
{
    private static Func<ItemErrorContext, ItemErrorAction> AnyPolicy => _ => default;

    // Same guard as SqlBulkCopyLoaderTests: Microsoft.Data.SqlClient's SqlPerformanceCounters cctor can throw on
    // Linux or locked-down runners, so the facts that need a real SqlConnection skip instead of fail there.
    private static readonly Lazy<bool> _sqlConnectionConstructible = new(IsSqlConnectionConstructible, LazyThreadSafetyMode.PublicationOnly);

    // Infrastructure check: which branch runs depends on the runner's
    // Microsoft.Data.SqlClient asset, not on the code under test, so it is the
    // one kind of member the coverage policy lets carry [ExcludeFromCodeCoverage].
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private static bool IsSqlConnectionConstructible()
    {
        try
        {
            using var probe = new SqlConnection();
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

    private static SqlConnection NewConnection()
    {
        Skip.IfNot(_sqlConnectionConstructible.Value, "Microsoft.Data.SqlClient cannot initialize on this runner (SqlPerformanceCounters cctor failed).");
        return new SqlConnection();
    }



    [Fact]
    public void SqlBulkCopyLoaderOptions_derives_from_LoaderOptions()
    {
        Assert.IsAssignableFrom<LoaderOptions>(new SqlBulkCopyLoaderOptions<TestRecord>());
    }



    [SkippableFact]
    public void Constructor_when_given_options_applies_the_inherited_settings()
    {
        using var connection = NewConnection();
        var policy = AnyPolicy;
        var options = new SqlBulkCopyLoaderOptions<TestRecord>
        {
            ReportingInterval = 5,
            SkipItemCount = 2,
            MaximumItemCount = 3,
            ErrorPolicy = policy,
        };

        var sut = new SqlBulkCopyLoader<TestRecord>(connection, options);

        Assert.Equal(5, sut.ReportingInterval);
        Assert.Equal(2, sut.SkipItemCount);
        Assert.Equal(3, sut.MaximumItemCount);
        Assert.Same(policy, sut.ErrorPolicy);
    }



    [SkippableFact]
    public void Constructor_when_given_options_applies_the_loaders_own_settings()
    {
        using var connection = NewConnection();
        Action<TestRecord, ICollection<ValidationResult>> onFailed = (_, _) => { };
        Action<object, ICollection<ValidationResult>> onNestedFailed = (_, _) => { };
        Func<PreLoadActionParameters, Task> pre = _ => Task.CompletedTask;
        Func<PostLoadActionParameters, Task> post = _ => Task.CompletedTask;
        var options = new SqlBulkCopyLoaderOptions<TestRecord>
        {
            BatchSize = 5_000,
            BulkCopyTimeout = 60,
            DestinationTableName = "Staging",
            DestinationSchemaName = "etl",
            EnableDataValidation = true,
            IsDryRun = true,
            ValidationFailureBehavior = ValidationFailureBehavior.Skip,
            OnValidationFailed = onFailed,
            OnNestedValidationFailed = onNestedFailed,
            PreAction = PreAction.CustomAction,
            PreLoadCustomAction = pre,
            PostAction = PostAction.CustomAction,
            PostLoadCustomAction = post,
        };

        var sut = new SqlBulkCopyLoader<TestRecord>(connection, options);

        Assert.Equal(5_000, sut.BatchSize);
        Assert.Equal(60, sut.BulkCopyTimeout);
        Assert.Equal("Staging", sut.DestinationTableName);
        Assert.Equal("etl", sut.DestinationSchemaName);
        Assert.True(sut.EnableDataValidation);
        Assert.True(sut.IsDryRun);
        Assert.Equal(ValidationFailureBehavior.Skip, sut.ValidationFailureBehavior);
        Assert.Same(onFailed, sut.OnValidationFailed);
        Assert.Same(onNestedFailed, sut.OnNestedValidationFailed);
        Assert.Equal(PreAction.CustomAction, sut.PreAction);
        Assert.Same(pre, sut.PreLoadCustomAction);
        Assert.Equal(PostAction.CustomAction, sut.PostAction);
        Assert.Same(post, sut.PostLoadCustomAction);
    }



    [SkippableFact]
    public void Constructor_when_options_are_omitted_matches_an_empty_record()
    {
        using var connection = NewConnection();

        var without = new SqlBulkCopyLoader<TestRecord>(connection);
        var empty = new SqlBulkCopyLoader<TestRecord>(connection, new SqlBulkCopyLoaderOptions<TestRecord>());

        Assert.Equal(empty.BatchSize, without.BatchSize);
        Assert.Equal(empty.BulkCopyTimeout, without.BulkCopyTimeout);
        Assert.Equal(empty.ReportingInterval, without.ReportingInterval);
        Assert.Equal(empty.SkipItemCount, without.SkipItemCount);
        Assert.Equal(empty.MaximumItemCount, without.MaximumItemCount);
        Assert.Equal(empty.ValidationFailureBehavior, without.ValidationFailureBehavior);
        Assert.False(without.IsDryRun);
        Assert.Null(without.DestinationTableName);
    }



    [SkippableFact]
    public void Record_defaults_match_the_loaders_defaults()
    {
        using var connection = NewConnection();
        var options = new SqlBulkCopyLoaderOptions<TestRecord>();

        var sut = new SqlBulkCopyLoader<TestRecord>(connection);

        Assert.Equal(sut.BatchSize, options.BatchSize);
        Assert.Equal(sut.BulkCopyTimeout, options.BulkCopyTimeout);
        Assert.Equal(sut.ValidationFailureBehavior, options.ValidationFailureBehavior);
        Assert.Equal(sut.PreAction, options.PreAction);
        Assert.Equal(sut.PostAction, options.PostAction);
        Assert.Equal(SqlBulkCopyOptions.Default, options.BulkCopyOptions);
    }



    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Record_when_BatchSize_is_below_one_throws_at_init(int batchSize)
    {
        var exception = Assert.Throws<ArgumentOutOfRangeException>
        (
            () => new SqlBulkCopyLoaderOptions<TestRecord> { BatchSize = batchSize }
        );

        Assert.Equal("value", exception.ParamName);
    }



    [Fact]
    public void Record_when_BulkCopyTimeout_is_zero_accepts_it()
    {
        // 0 means "no timeout" to SqlBulkCopy, so it is the lowest valid value: pins the
        // guard as `< 0`, not `<= 0` (#414, Stryker equality mutant on the init accessor).
        var options = new SqlBulkCopyLoaderOptions<TestRecord> { BulkCopyTimeout = 0 };

        Assert.Equal(0, options.BulkCopyTimeout);
    }



    [Fact]
    public void Record_when_BulkCopyTimeout_is_negative_throws_at_init()
    {
        var exception = Assert.Throws<ArgumentOutOfRangeException>
        (
            () => new SqlBulkCopyLoaderOptions<TestRecord> { BulkCopyTimeout = -1 }
        );

        Assert.Equal("value", exception.ParamName);
    }



    [Fact]
    public void Internal_constructor_applies_the_record_too()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var options = new SqlBulkCopyLoaderOptions<TestRecord> { IsDryRun = true, BatchSize = 7, SkipItemCount = 1 };

        var sut = new SqlBulkCopyLoader<TestRecord>(factory, timer: null, options: options);

        Assert.True(sut.IsDryRun);
        Assert.Equal(7, sut.BatchSize);
        Assert.Equal(1, sut.SkipItemCount);
    }



    [SkippableFact]
    public void Overload_resolution_positional_shapes_still_bind_as_before()
    {
        // Compile-time guards: the shipped (connection, logger) overload keeps winning a two-argument
        // call with a positional null (all arguments supplied beats default substitution), and the
        // three-argument null shape reaches the options constructor because null is not convertible
        // to the SqlBulkCopyOptions enum of the older four-parameter overload. Each shape sits in its
        // own lambda, and the constructor named by that lambda's newobj instruction is the overload
        // the compiler bound.
        using var connection = NewConnection();

        Func<SqlConnection, SqlBulkCopyLoader<TestRecord>> viaLogger = c => new SqlBulkCopyLoader<TestRecord>(c, null);
        Func<SqlConnection, SqlBulkCopyLoader<TestRecord>> viaOptions = c => new SqlBulkCopyLoader<TestRecord>(c, null, null);
        Func<SqlConnection, SqlBulkCopyLoader<TestRecord>> viaTransaction = c => new SqlBulkCopyLoader<TestRecord>(c, transaction: null);

        var connectionAndLogger = new[]
        {
            typeof(SqlConnection),
            typeof(ILogger<SqlBulkCopyLoader<TestRecord>>)
        };
        var connectionOptionsTransactionAndLogger = new[]
        {
            typeof(SqlConnection),
            typeof(SqlBulkCopyLoaderOptions<TestRecord>),
            typeof(SqlTransaction),
            typeof(ILogger<SqlBulkCopyLoader<TestRecord>>)
        };

        Assert.Equal(connectionAndLogger, BoundConstructorParameterTypes(viaLogger));
        Assert.Equal(connectionOptionsTransactionAndLogger, BoundConstructorParameterTypes(viaOptions));
        Assert.Equal(connectionOptionsTransactionAndLogger, BoundConstructorParameterTypes(viaTransaction));

        // Each shape still constructs a loader.
        Assert.NotNull(viaLogger(connection));
        Assert.NotNull(viaOptions(connection));
        Assert.NotNull(viaTransaction(connection));
    }



    // Reads the constructor a one-expression `c => new T(...)` lambda calls: its IL ends with
    // `newobj <token>; ret`, so the metadata token sits in the four bytes before the final ret.
    private static Type[] BoundConstructorParameterTypes(Func<SqlConnection, SqlBulkCopyLoader<TestRecord>> factory)
    {
        var il = factory.Method.GetMethodBody()?.GetILAsByteArray();

        Assert.NotNull(il);

        Assert.Equal(0x73, il[il.Length - 6]); // newobj
        Assert.Equal(0x2A, il[il.Length - 1]); // ret

        var constructor = factory.Method.Module.ResolveMethod(BitConverter.ToInt32(il, il.Length - 5))!;

        Assert.Equal(typeof(SqlBulkCopyLoader<TestRecord>), constructor.DeclaringType);

        return Array.ConvertAll(constructor.GetParameters(), parameter => parameter.ParameterType);
    }
}
