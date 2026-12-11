using System;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures;
using Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;
using Xunit;
using static Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures.AsyncEnumerableHelpers;
using static Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures.RowReader;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration;

/// <summary>
/// Nested collection properties write their elements to the child's own table,
/// recursively, against a real <c>SqlBulkCopy</c> (#734).
/// </summary>
[Collection("SqlServer")]
public class NestedTableIntegrationTests
{
    private readonly SqlServerFixture _fixture;



    public NestedTableIntegrationTests(SqlServerFixture fixture)
    {
        _fixture = fixture;
    }



    [SkippableFact]
    public async Task LoadAsync_when_record_has_nested_collections_writes_child_and_grandchild_rows()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreateOrderTablesAsync(connection);

        var sut = new SqlBulkCopyLoader<OrderRecord>(connection);

        await sut.LoadAsync(ToAsyncEnumerableAsync(CreateOrders()));

        await AssertOrderTablesHoldExpectedRowsAsync(connection);
    }



    [SkippableFact]
    public async Task LoadAsync_when_nested_load_runs_in_external_transaction_rolls_back_every_table()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreateOrderTablesAsync(connection);

        using (var transaction = (SqlTransaction)await connection.BeginTransactionAsync())
        {
            var sut = new SqlBulkCopyLoader<OrderRecord>(connection, options: null, transaction);

            await sut.LoadAsync(ToAsyncEnumerableAsync(CreateOrders()));

            await transaction.RollbackAsync();
        }

        Assert.Equal(0, await TestSchema.CountRowsAsync(connection, "[dbo].[Orders]"));
        Assert.Equal(0, await TestSchema.CountRowsAsync(connection, "[dbo].[OrderLines]"));
        Assert.Equal(0, await TestSchema.CountRowsAsync(connection, "[dbo].[OrderLineNotes]"));
    }



    [SkippableFact]
    public async Task LoadAsync_when_nested_load_runs_in_external_transaction_commits_every_table()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreateOrderTablesAsync(connection);

        using (var transaction = (SqlTransaction)await connection.BeginTransactionAsync())
        {
            var sut = new SqlBulkCopyLoader<OrderRecord>(connection, options: null, transaction);

            await sut.LoadAsync(ToAsyncEnumerableAsync(CreateOrders()));

            await transaction.CommitAsync();
        }

        await AssertOrderTablesHoldExpectedRowsAsync(connection);
    }



    private static OrderRecord[] CreateOrders() => new[]
    {
        new OrderRecord
        {
            OrderId = 1,
            Customer = "alice",
            Lines = new[]
            {
                new OrderLineRecord
                {
                    OrderId = 1,
                    LineNumber = 1,
                    Sku = "SKU-A",
                    Notes = new[]
                    {
                        new OrderLineNoteRecord { OrderId = 1, LineNumber = 1, Text = "gift wrap" },
                        new OrderLineNoteRecord { OrderId = 1, LineNumber = 1, Text = "fragile" },
                    },
                },
                new OrderLineRecord { OrderId = 1, LineNumber = 2, Sku = "SKU-B" },
            },
        },
        // An order with no lines contributes a parent row and nothing else.
        new OrderRecord { OrderId = 2, Customer = "bob", Lines = Array.Empty<OrderLineRecord>() },
        new OrderRecord
        {
            OrderId = 3,
            Customer = "carol",
            Lines = new[]
            {
                new OrderLineRecord
                {
                    OrderId = 3,
                    LineNumber = 1,
                    Sku = "SKU-C",
                    Notes = new[] { new OrderLineNoteRecord { OrderId = 3, LineNumber = 1, Text = "rush" } },
                },
            },
        },
    };



    private static async Task CreateOrderTablesAsync(SqlConnection connection)
    {
        await TestSchema.DropIfExistsAsync(connection, "[dbo].[OrderLineNotes]").ConfigureAwait(false);
        await TestSchema.DropIfExistsAsync(connection, "[dbo].[OrderLines]").ConfigureAwait(false);
        await TestSchema.DropIfExistsAsync(connection, "[dbo].[Orders]").ConfigureAwait(false);
        await TestSchema.ExecuteAsync
        (
            connection,
            @"CREATE TABLE [dbo].[Orders] (
                OrderId INT NOT NULL,
                Customer NVARCHAR(50) NOT NULL
            );
            CREATE TABLE [dbo].[OrderLines] (
                OrderId INT NOT NULL,
                LineNumber INT NOT NULL,
                Sku NVARCHAR(20) NOT NULL
            );
            CREATE TABLE [dbo].[OrderLineNotes] (
                OrderId INT NOT NULL,
                LineNumber INT NOT NULL,
                Text NVARCHAR(100) NOT NULL
            );"
        ).ConfigureAwait(false);
    }



    private static async Task AssertOrderTablesHoldExpectedRowsAsync(SqlConnection connection)
    {
        Assert.Equal
        (
            new[] { (1, "alice"), (2, "bob"), (3, "carol") },
            await ReadAllAsync
            (
                connection,
                "SELECT OrderId, Customer FROM [dbo].[Orders] ORDER BY OrderId",
                reader => (reader.GetInt32(0), reader.GetString(1))
            ).ConfigureAwait(false)
        );

        Assert.Equal
        (
            new[] { (1, 1, "SKU-A"), (1, 2, "SKU-B"), (3, 1, "SKU-C") },
            await ReadAllAsync
            (
                connection,
                "SELECT OrderId, LineNumber, Sku FROM [dbo].[OrderLines] ORDER BY OrderId, LineNumber",
                reader => (reader.GetInt32(0), reader.GetInt32(1), reader.GetString(2))
            ).ConfigureAwait(false)
        );

        Assert.Equal
        (
            new[] { (1, 1, "fragile"), (1, 1, "gift wrap"), (3, 1, "rush") },
            await ReadAllAsync
            (
                connection,
                "SELECT OrderId, LineNumber, Text FROM [dbo].[OrderLineNotes] ORDER BY OrderId, LineNumber, Text",
                reader => (reader.GetInt32(0), reader.GetInt32(1), reader.GetString(2))
            ).ConfigureAwait(false)
        );
    }
}
