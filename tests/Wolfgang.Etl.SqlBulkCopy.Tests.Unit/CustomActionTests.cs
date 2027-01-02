using System;
using System.Collections.Generic;
using System.Linq;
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
/// Custom pre- and post-load actions run once per load and receive the loader's own
/// connection, table, columns, timeout, logger and token (#867). An empty source lets the
/// load finish without opening the connection.
/// </summary>
public class CustomActionTests
{
    private static async IAsyncEnumerable<TestRecord> EmptySourceAsync()
    {
        await Task.CompletedTask.ConfigureAwait(false);
        yield break;
    }



    private static SqlBulkCopyLoader<TestRecord> CreateSut
    (
        SqlConnection connection,
        RecordingCustomActions actions,
        RecordingLogger<SqlBulkCopyLoader<TestRecord>> logger
    )
    {
        return new SqlBulkCopyLoader<TestRecord>
        (
            connection,
            new SqlBulkCopyLoaderOptions<TestRecord>
            {
                BulkCopyTimeout = 45,
                PreAction = PreAction.CustomAction,
                PreLoadCustomAction = actions.PreLoadAsync,
                PostAction = PostAction.CustomAction,
                PostLoadCustomAction = actions.PostLoadAsync
            },
            transaction: null,
            logger
        );
    }



    [SkippableFact]
    public async Task The_custom_pre_action_runs_once_with_the_loader_state()
    {
        SqlConnectionAvailability.SkipUnlessConstructible();

        using var cts = new CancellationTokenSource();
        using var connection = new SqlConnection("Server=.;Encrypt=True;");
        var actions = new RecordingCustomActions();
        var logger = new RecordingLogger<SqlBulkCopyLoader<TestRecord>>();

        await CreateSut(connection, actions, logger).LoadAsync(EmptySourceAsync(), cts.Token);

        var parameters = Assert.Single(actions.PreLoadCalls);
        Assert.Same(connection, parameters.Connection);
        Assert.Null(parameters.Transaction);
        Assert.Equal("dbo", parameters.SchemaName);
        Assert.Equal("TestRecords", parameters.TableName);
        Assert.Equal(45, parameters.CommandTimeout);
        Assert.Equal(new[] { "Id", "FullName", "Amount" }, parameters.ColumnMappings.Select(c => c.ColumnName));
        Assert.Same(logger, parameters.Logger);
        Assert.Equal(cts.Token, parameters.CancellationToken);
        Assert.Contains("Executing pre-action: CustomAction.", logger.Entries);
    }



    [SkippableFact]
    public async Task The_custom_post_action_runs_once_with_the_loader_state()
    {
        SqlConnectionAvailability.SkipUnlessConstructible();

        using var cts = new CancellationTokenSource();
        using var connection = new SqlConnection("Server=.;Encrypt=True;");
        var actions = new RecordingCustomActions();
        var logger = new RecordingLogger<SqlBulkCopyLoader<TestRecord>>();

        await CreateSut(connection, actions, logger).LoadAsync(EmptySourceAsync(), cts.Token);

        var parameters = Assert.Single(actions.PostLoadCalls);
        Assert.Same(connection, parameters.Connection);
        Assert.Null(parameters.Transaction);
        Assert.Equal("dbo", parameters.SchemaName);
        Assert.Equal("TestRecords", parameters.TableName);
        Assert.Equal(45, parameters.CommandTimeout);
        Assert.Equal(new[] { "Id", "FullName", "Amount" }, parameters.ColumnMappings.Select(c => c.ColumnName));
        Assert.Same(logger, parameters.Logger);
        Assert.Equal(cts.Token, parameters.CancellationToken);
        Assert.Contains("Executing post-action: CustomAction.", logger.Entries);
    }
}
