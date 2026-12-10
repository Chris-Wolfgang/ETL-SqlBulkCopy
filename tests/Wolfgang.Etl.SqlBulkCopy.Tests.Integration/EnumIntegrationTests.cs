using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures;
using Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;
using Xunit;
using static Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures.AsyncEnumerableHelpers;
using static Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures.RowReader;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration;

/// <summary>
/// Enum properties reach a real <c>SqlBulkCopy</c> as their underlying integral
/// value, in a column of the matching width (#734).
/// </summary>
[Collection("SqlServer")]
public class EnumIntegrationTests
{
    private readonly SqlServerFixture _fixture;



    public EnumIntegrationTests(SqlServerFixture fixture)
    {
        _fixture = fixture;
    }



    [SkippableFact]
    public async Task LoadAsync_when_record_has_enum_properties_stores_underlying_values()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await TestSchema.DropIfExistsAsync(connection, "[dbo].[EnumRows]");
        await TestSchema.ExecuteAsync
        (
            connection,
            @"CREATE TABLE [dbo].[EnumRows] (
                Id INT NOT NULL,
                Status INT NOT NULL,
                Priority TINYINT NOT NULL,
                Flags BIGINT NOT NULL
            )"
        );

        var items = new[]
        {
            new EnumRecord { Id = 1, Status = OrderStatus.Pending, Priority = Priority.Low, Flags = LongBackedValue.None },
            new EnumRecord { Id = 2, Status = OrderStatus.Cancelled, Priority = Priority.High, Flags = LongBackedValue.Big },
        };

        var sut = new SqlBulkCopyLoader<EnumRecord>(connection);

        await sut.LoadAsync(ToAsyncEnumerableAsync(items));

        // Read the raw integral columns, not enums, so the assertion is on what SQL stored.
        var actual = await ReadAllAsync
        (
            connection,
            "SELECT Id, Status, Priority, Flags FROM [dbo].[EnumRows] ORDER BY Id",
            reader => (reader.GetInt32(0), reader.GetInt32(1), reader.GetByte(2), reader.GetInt64(3))
        );

        Assert.Equal
        (
            new[]
            {
                (1, 1, (byte)10, 0L),
                (2, 3, (byte)200, 1L << 40),
            },
            actual
        );
    }
}
