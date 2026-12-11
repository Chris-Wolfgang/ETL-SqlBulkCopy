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
/// Writes every supported column type, and null values, through a real
/// <c>SqlBulkCopy</c> and reads the stored values back (#734). The unit suite can
/// only see what the loader hands to its wrapper; these tests see what SqlClient's
/// own conversions made of it.
/// </summary>
[Collection("SqlServer")]
public class SupportedTypesIntegrationTests
{
    private readonly SqlServerFixture _fixture;



    public SupportedTypesIntegrationTests(SqlServerFixture fixture)
    {
        _fixture = fixture;
    }



    [SkippableFact]
    public async Task LoadAsync_when_record_has_every_supported_type_stores_each_value()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await TestSchema.DropIfExistsAsync(connection, "[dbo].[AllTypes]");
        await TestSchema.ExecuteAsync
        (
            connection,
            @"CREATE TABLE [dbo].[AllTypes] (
                Id INT NOT NULL,
                BoolValue BIT NOT NULL,
                ByteValue TINYINT NOT NULL,
                CharValue NCHAR(1) NOT NULL,
                ShortValue SMALLINT NOT NULL,
                LongValue BIGINT NOT NULL,
                FloatValue REAL NOT NULL,
                DoubleValue FLOAT NOT NULL,
                DecimalValue DECIMAL(19,4) NOT NULL,
                StringValue NVARCHAR(200) NOT NULL,
                BytesValue VARBINARY(MAX) NOT NULL,
                GuidValue UNIQUEIDENTIFIER NOT NULL,
                DateTimeValue DATETIME2(7) NOT NULL,
                DateTimeOffsetValue DATETIMEOFFSET(7) NOT NULL,
                TimeSpanValue TIME(7) NOT NULL,
                DateOnlyValue DATE NOT NULL,
                TimeOnlyValue TIME(7) NOT NULL
            )"
        );

        var expected = new[]
        {
            new AllTypesRecord
            {
                Id = 1,
                BoolValue = true,
                ByteValue = byte.MaxValue,
                CharValue = '\u00E9',
                ShortValue = short.MaxValue,
                LongValue = long.MaxValue,
                FloatValue = 3.25f,
                DoubleValue = Math.PI,
                DecimalValue = 123456789012345.6789m,
                StringValue = "h\u00E9llo \u2013 \u4E16\u754C",
                BytesValue = new byte[] { 0x00, 0x01, 0x7F, 0x80, 0xFF },
                GuidValue = new Guid("0f8fad5b-d9cb-469f-a165-70867728950e"),
                DateTimeValue = new DateTime(2026, 12, 10, 13, 45, 30, DateTimeKind.Unspecified).AddTicks(1234567),
                DateTimeOffsetValue = new DateTimeOffset(2026, 12, 10, 13, 45, 30, TimeSpan.FromMinutes(330)).AddTicks(7654321),
                TimeSpanValue = new TimeSpan(0, 23, 59, 59).Add(TimeSpan.FromTicks(9999999)),
                DateOnlyValue = new DateOnly(2024, 2, 29),
                TimeOnlyValue = new TimeOnly(6, 30, 15).Add(TimeSpan.FromTicks(1)),
            },
            new AllTypesRecord
            {
                Id = 2,
                BoolValue = false,
                ByteValue = byte.MinValue,
                CharValue = 'A',
                ShortValue = short.MinValue,
                LongValue = long.MinValue,
                FloatValue = -0.5f,
                DoubleValue = double.MaxValue,
                DecimalValue = -1m,
                StringValue = string.Empty,
                BytesValue = Array.Empty<byte>(),
                GuidValue = Guid.Empty,
                DateTimeValue = DateTime.MinValue,
                DateTimeOffsetValue = DateTimeOffset.MinValue,
                TimeSpanValue = TimeSpan.Zero,
                DateOnlyValue = DateOnly.MinValue,
                TimeOnlyValue = TimeOnly.MinValue,
            },
        };

        var sut = new SqlBulkCopyLoader<AllTypesRecord>(connection);

        await sut.LoadAsync(ToAsyncEnumerableAsync(expected));

        var actual = await ReadAllAsync
        (
            connection,
            "SELECT * FROM [dbo].[AllTypes] ORDER BY Id",
            reader => new AllTypesRecord
            {
                Id = reader.GetInt32(reader.GetOrdinal("Id")),
                BoolValue = reader.GetBoolean(reader.GetOrdinal("BoolValue")),
                ByteValue = reader.GetByte(reader.GetOrdinal("ByteValue")),
                CharValue = reader.GetString(reader.GetOrdinal("CharValue"))[0],
                ShortValue = reader.GetInt16(reader.GetOrdinal("ShortValue")),
                LongValue = reader.GetInt64(reader.GetOrdinal("LongValue")),
                FloatValue = reader.GetFloat(reader.GetOrdinal("FloatValue")),
                DoubleValue = reader.GetDouble(reader.GetOrdinal("DoubleValue")),
                DecimalValue = reader.GetDecimal(reader.GetOrdinal("DecimalValue")),
                StringValue = reader.GetString(reader.GetOrdinal("StringValue")),
                BytesValue = reader.GetFieldValue<byte[]>(reader.GetOrdinal("BytesValue")),
                GuidValue = reader.GetGuid(reader.GetOrdinal("GuidValue")),
                DateTimeValue = reader.GetDateTime(reader.GetOrdinal("DateTimeValue")),
                DateTimeOffsetValue = reader.GetDateTimeOffset(reader.GetOrdinal("DateTimeOffsetValue")),
                TimeSpanValue = reader.GetTimeSpan(reader.GetOrdinal("TimeSpanValue")),
                DateOnlyValue = reader.GetFieldValue<DateOnly>(reader.GetOrdinal("DateOnlyValue")),
                TimeOnlyValue = reader.GetFieldValue<TimeOnly>(reader.GetOrdinal("TimeOnlyValue")),
            }
        );

        Assert.Equal(expected.Length, actual.Count);
        for (var i = 0; i < expected.Length; i++)
        {
            // byte[] compares by reference in the record's Equals, so check it on its own
            // and then compare everything else as a whole.
            Assert.Equal(expected[i].BytesValue, actual[i].BytesValue);
            Assert.Equal
            (
                expected[i] with { BytesValue = actual[i].BytesValue },
                actual[i]
            );
        }

        // DateTimeOffset equality compares instants only; pin the stored offset too.
        Assert.Equal(TimeSpan.FromMinutes(330), actual[0].DateTimeOffsetValue.Offset);
    }



    [SkippableFact]
    public async Task LoadAsync_when_nullable_properties_are_null_or_set_stores_null_or_the_value()
    {
        Skip.IfNot(_fixture.IsAvailable, _fixture.UnavailableReason ?? "SQL Server container unavailable.");

        await using var connection = await _fixture.OpenConnectionAsync();
        await CreateNullableTypesTableAsync(connection);

        var expected = new[]
        {
            // Every nullable property null: each column must read back as SQL NULL
            // (IsDBNull), not as the type's default value.
            new NullableTypesRecord { Id = 1 },
            new NullableTypesRecord
            {
                Id = 2,
                BoolValue = true,
                ByteValue = 42,
                CharValue = 'z',
                ShortValue = -12345,
                IntValue = int.MinValue,
                LongValue = 9_000_000_000L,
                FloatValue = 1.5f,
                DoubleValue = -2.25,
                DecimalValue = 0.0001m,
                StringValue = "value",
                BytesValue = new byte[] { 0xDE, 0xAD, 0xBE, 0xEF },
                GuidValue = new Guid("7c9e6679-7425-40de-944b-e07fc1f90ae7"),
                DateTimeValue = new DateTime(1999, 12, 31, 23, 59, 59, DateTimeKind.Unspecified),
                DateTimeOffsetValue = new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.FromHours(-8)),
                TimeSpanValue = TimeSpan.FromMinutes(90),
                DateOnlyValue = new DateOnly(1970, 1, 1),
                TimeOnlyValue = new TimeOnly(12, 0),
                StatusValue = OrderStatus.Shipped,
            },
        };

        var sut = new SqlBulkCopyLoader<NullableTypesRecord>(connection);

        await sut.LoadAsync(ToAsyncEnumerableAsync(expected));

        var actual = await ReadAllAsync
        (
            connection,
            "SELECT * FROM [dbo].[NullableTypes] ORDER BY Id",
            reader => new NullableTypesRecord
            {
                Id = reader.GetInt32(reader.GetOrdinal("Id")),
                BoolValue = GetNullableStruct<bool>(reader, "BoolValue"),
                ByteValue = GetNullableStruct<byte>(reader, "ByteValue"),
                CharValue = GetNullableClass<string>(reader, "CharValue")?[0],
                ShortValue = GetNullableStruct<short>(reader, "ShortValue"),
                IntValue = GetNullableStruct<int>(reader, "IntValue"),
                LongValue = GetNullableStruct<long>(reader, "LongValue"),
                FloatValue = GetNullableStruct<float>(reader, "FloatValue"),
                DoubleValue = GetNullableStruct<double>(reader, "DoubleValue"),
                DecimalValue = GetNullableStruct<decimal>(reader, "DecimalValue"),
                StringValue = GetNullableClass<string>(reader, "StringValue"),
                BytesValue = GetNullableClass<byte[]>(reader, "BytesValue"),
                GuidValue = GetNullableStruct<Guid>(reader, "GuidValue"),
                DateTimeValue = GetNullableStruct<DateTime>(reader, "DateTimeValue"),
                DateTimeOffsetValue = GetNullableStruct<DateTimeOffset>(reader, "DateTimeOffsetValue"),
                TimeSpanValue = GetNullableStruct<TimeSpan>(reader, "TimeSpanValue"),
                DateOnlyValue = GetNullableStruct<DateOnly>(reader, "DateOnlyValue"),
                TimeOnlyValue = GetNullableStruct<TimeOnly>(reader, "TimeOnlyValue"),
                StatusValue = (OrderStatus?)GetNullableStruct<int>(reader, "StatusValue"),
            }
        );

        Assert.Equal(expected.Length, actual.Count);
        for (var i = 0; i < expected.Length; i++)
        {
            Assert.Equal(expected[i].BytesValue, actual[i].BytesValue);
            Assert.Equal
            (
                expected[i] with { BytesValue = actual[i].BytesValue },
                actual[i]
            );
        }
    }



    private static async Task CreateNullableTypesTableAsync(SqlConnection connection)
    {
        await TestSchema.DropIfExistsAsync(connection, "[dbo].[NullableTypes]").ConfigureAwait(false);
        await TestSchema.ExecuteAsync
        (
            connection,
            @"CREATE TABLE [dbo].[NullableTypes] (
                Id INT NOT NULL,
                BoolValue BIT NULL,
                ByteValue TINYINT NULL,
                CharValue NCHAR(1) NULL,
                ShortValue SMALLINT NULL,
                IntValue INT NULL,
                LongValue BIGINT NULL,
                FloatValue REAL NULL,
                DoubleValue FLOAT NULL,
                DecimalValue DECIMAL(19,4) NULL,
                StringValue NVARCHAR(200) NULL,
                BytesValue VARBINARY(MAX) NULL,
                GuidValue UNIQUEIDENTIFIER NULL,
                DateTimeValue DATETIME2(7) NULL,
                DateTimeOffsetValue DATETIMEOFFSET(7) NULL,
                TimeSpanValue TIME(7) NULL,
                DateOnlyValue DATE NULL,
                TimeOnlyValue TIME(7) NULL,
                StatusValue INT NULL
            )"
        ).ConfigureAwait(false);
    }
}
