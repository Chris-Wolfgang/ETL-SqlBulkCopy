using System.Collections.Generic;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures;
using Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;
using Xunit;
using static Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures.AsyncEnumerableHelpers;
using static Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures.RowReader;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration;

/// <summary>
/// <see cref="PreAction.DeleteAllRecords"/> and <see cref="PreAction.TruncateTable"/>
/// run on the caller's transaction, so they commit or roll back together with the
/// bulk insert that follows them (#734).
/// </summary>
[Collection("SqlServer")]
public class PreActionTransactionIntegrationTests
{
    private readonly SqlServerFixture _fixture;



    public PreActionTransactionIntegrationTests(SqlServerFixture fixture)
    {
        _fixture = fixture;
    }



    [SkippableTheory]
    [InlineData(PreAction.DeleteAllRecords)]
    [InlineData(PreAction.TruncateTable)]
    public async Task LoadAsync_when_pre_action_runs_in_committed_transaction_replaces_existing_rows(PreAction preAction)
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreateWidgetsWithExistingRowsAsync(connection);

        using (var transaction = (SqlTransaction)await connection.BeginTransactionAsync())
        {
            await LoadFreshWidgetsAsync(connection, transaction, preAction);

            await transaction.CommitAsync();
        }

        Assert.Equal
        (
            new[] { (100, "fresh-1"), (101, "fresh-2") },
            await ReadWidgetsAsync(connection)
        );
    }



    [SkippableTheory]
    [InlineData(PreAction.DeleteAllRecords)]
    [InlineData(PreAction.TruncateTable)]
    public async Task LoadAsync_when_pre_action_runs_in_rolled_back_transaction_keeps_existing_rows(PreAction preAction)
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreateWidgetsWithExistingRowsAsync(connection);

        using (var transaction = (SqlTransaction)await connection.BeginTransactionAsync())
        {
            await LoadFreshWidgetsAsync(connection, transaction, preAction);

            await transaction.RollbackAsync();
        }

        Assert.Equal
        (
            new[] { (1, "existing-1"), (2, "existing-2"), (3, "existing-3") },
            await ReadWidgetsAsync(connection)
        );
    }



    private static async Task LoadFreshWidgetsAsync
    (
        SqlConnection connection,
        SqlTransaction transaction,
        PreAction preAction
    )
    {
        var sut = new SqlBulkCopyLoader<WidgetRecord>
        (
            connection,
            new SqlBulkCopyLoaderOptions<WidgetRecord> { PreAction = preAction },
            transaction
        );

        var items = new[]
        {
            new WidgetRecord { Id = 100, Name = "fresh-1", Price = 1m },
            new WidgetRecord { Id = 101, Name = "fresh-2", Price = 2m },
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(items)).ConfigureAwait(false);

        // Inside the transaction the pre-action has already removed the old rows.
        Assert.Equal
        (
            new[] { (100, "fresh-1"), (101, "fresh-2") },
            await ReadWidgetsAsync(connection, transaction).ConfigureAwait(false)
        );
    }



    private static async Task CreateWidgetsWithExistingRowsAsync(SqlConnection connection)
    {
        await TestSchema.DropIfExistsAsync(connection, "[dbo].[Widgets]").ConfigureAwait(false);
        await TestSchema.ExecuteAsync
        (
            connection,
            @"CREATE TABLE [dbo].[Widgets] (
                Id INT NOT NULL,
                WidgetName NVARCHAR(100) NOT NULL,
                Price DECIMAL(18,2) NOT NULL
            );
            INSERT INTO [dbo].[Widgets] (Id, WidgetName, Price) VALUES
                (1, N'existing-1', 1), (2, N'existing-2', 2), (3, N'existing-3', 3);"
        ).ConfigureAwait(false);
    }



    private static Task<IReadOnlyList<(int, string)>> ReadWidgetsAsync
    (
        SqlConnection connection,
        SqlTransaction? transaction = null
    ) =>
        ReadAllAsync
        (
            connection,
            "SELECT Id, WidgetName FROM [dbo].[Widgets] ORDER BY Id",
            reader => (reader.GetInt32(0), reader.GetString(1)),
            transaction
        );
}
