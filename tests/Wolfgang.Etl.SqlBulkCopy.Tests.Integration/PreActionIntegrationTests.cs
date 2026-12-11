using System.Collections.Generic;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures;
using Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;
using Xunit;
using static Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures.AsyncEnumerableHelpers;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration;

[Collection("SqlServer")]
public class PreActionIntegrationTests
{
    private readonly SqlServerFixture _fixture;



    public PreActionIntegrationTests(SqlServerFixture fixture)
    {
        _fixture = fixture;
    }



    private static async Task CreatePopulatedWidgetsTableAsync(SqlConnection connection, int existingRowCount)
    {
        await TestSchema.DropIfExistsAsync(connection, "[dbo].[Widgets]").ConfigureAwait(false);
        await TestSchema.ExecuteAsync
        (
            connection,
            @"CREATE TABLE [dbo].[Widgets] (
                Id INT NOT NULL,
                WidgetName NVARCHAR(100) NOT NULL,
                Price DECIMAL(18,2) NOT NULL
            )"
        ).ConfigureAwait(false);

        for (var i = 1; i <= existingRowCount; i++)
        {
            await TestSchema.ExecuteAsync
            (
                connection,
                $"INSERT INTO [dbo].[Widgets] (Id, WidgetName, Price) VALUES ({i}, N'existing-{i}', {i})"
            ).ConfigureAwait(false);
        }
    }



    [SkippableFact]
    public async Task PreAction_DeleteAllRecords_clears_existing_rows_before_load()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreatePopulatedWidgetsTableAsync(connection, existingRowCount: 5);

        var sut = new SqlBulkCopyLoader<WidgetRecord>
        (
            connection,
            new SqlBulkCopyLoaderOptions<WidgetRecord>
            {
                PreAction = PreAction.DeleteAllRecords
            }
        );

        var newItems = new[]
        {
            new WidgetRecord { Id = 100, Name = "fresh", Price = 1m }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(newItems));

        Assert.Equal(1, await TestSchema.CountRowsAsync(connection, "[dbo].[Widgets]"));
    }



    [SkippableFact]
    public async Task PreAction_TruncateTable_clears_existing_rows_before_load()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreatePopulatedWidgetsTableAsync(connection, existingRowCount: 5);

        var sut = new SqlBulkCopyLoader<WidgetRecord>
        (
            connection,
            new SqlBulkCopyLoaderOptions<WidgetRecord>
            {
                PreAction = PreAction.TruncateTable
            }
        );

        var newItems = new[]
        {
            new WidgetRecord { Id = 100, Name = "fresh", Price = 1m }
        };

        await sut.LoadAsync(ToAsyncEnumerableAsync(newItems));

        Assert.Equal(1, await TestSchema.CountRowsAsync(connection, "[dbo].[Widgets]"));
    }



    // Parent and child tables with a foreign key from the child to the parent, each
    // seeded with one row, so a parent-first delete would hit the constraint (#606).
    private static async Task CreateParentChildTablesWithForeignKeyAsync(SqlConnection connection)
    {
        await TestSchema.DropIfExistsAsync(connection, "[dbo].[FkChildren]").ConfigureAwait(false);
        await TestSchema.DropIfExistsAsync(connection, "[dbo].[FkParents]").ConfigureAwait(false);
        await TestSchema.ExecuteAsync
        (
            connection,
            "CREATE TABLE [dbo].[FkParents] (Id INT NOT NULL PRIMARY KEY)"
        ).ConfigureAwait(false);
        await TestSchema.ExecuteAsync
        (
            connection,
            @"CREATE TABLE [dbo].[FkChildren] (
                Id INT NOT NULL,
                ParentId INT NOT NULL CONSTRAINT FK_FkChildren_FkParents REFERENCES [dbo].[FkParents] (Id)
            )"
        ).ConfigureAwait(false);
        await TestSchema.ExecuteAsync(connection, "INSERT INTO [dbo].[FkParents] (Id) VALUES (1)").ConfigureAwait(false);
        await TestSchema.ExecuteAsync(connection, "INSERT INTO [dbo].[FkChildren] (Id, ParentId) VALUES (10, 1)").ConfigureAwait(false);
    }



    private static FkParentRecord[] CreateFreshParentWithTwoChildren() =>
        new[]
        {
            new FkParentRecord
            {
                Id = 2,
                Children = new List<FkChildRecord>
                {
                    new() { Id = 20, ParentId = 2 },
                    new() { Id = 21, ParentId = 2 },
                },
            },
        };



    [SkippableFact]
    public async Task PreAction_DeleteAllRecords_clears_a_child_table_with_a_foreign_key_before_its_parent()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreateParentChildTablesWithForeignKeyAsync(connection);

        var sut = new SqlBulkCopyLoader<FkParentRecord>
        (
            connection,
            new SqlBulkCopyLoaderOptions<FkParentRecord>
            {
                PreAction = PreAction.DeleteAllRecords
            }
        );

        await sut.LoadAsync(ToAsyncEnumerableAsync(CreateFreshParentWithTwoChildren()));

        Assert.Equal(1, await TestSchema.CountRowsAsync(connection, "[dbo].[FkParents]"));
        Assert.Equal(2, await TestSchema.CountRowsAsync(connection, "[dbo].[FkChildren]"));
    }



    [SkippableFact]
    public async Task PreAction_TruncateTable_on_a_parent_referenced_by_a_foreign_key_is_refused_by_SQL_Server()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreateParentChildTablesWithForeignKeyAsync(connection);

        var sut = new SqlBulkCopyLoader<FkParentRecord>
        (
            connection,
            new SqlBulkCopyLoaderOptions<FkParentRecord>
            {
                PreAction = PreAction.TruncateTable
            }
        );

        // The child table truncates first; the parent then fails because a foreign key
        // references it, even with the child table empty. The docs point FK schemas to
        // DeleteAllRecords for this reason.
        var ex = await Assert.ThrowsAsync<SqlException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(CreateFreshParentWithTwoChildren()))
        );

        Assert.Equal(4712, ex.Number);
        Assert.Equal(0, await TestSchema.CountRowsAsync(connection, "[dbo].[FkChildren]"));
        Assert.Equal(1, await TestSchema.CountRowsAsync(connection, "[dbo].[FkParents]"));
    }



    [SkippableFact]
    public async Task PreAction_CustomAction_invokes_delegate_with_connection()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreatePopulatedWidgetsTableAsync(connection, existingRowCount: 0);

        SqlConnection? capturedConnection = null;
        string? capturedTableName = null;

        var sut = new SqlBulkCopyLoader<WidgetRecord>
        (
            connection,
            new SqlBulkCopyLoaderOptions<WidgetRecord>
            {
                PreAction = PreAction.CustomAction,
                PreLoadCustomAction = parameters =>
                {
                    capturedConnection = parameters.Connection;
                    capturedTableName = parameters.TableName;
                    return Task.CompletedTask;
                }
            }
        );

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new WidgetRecord { Id = 1, Name = "x", Price = 1m } }));

        Assert.Same(connection, capturedConnection);
        Assert.Equal("Widgets", capturedTableName);
    }
}
