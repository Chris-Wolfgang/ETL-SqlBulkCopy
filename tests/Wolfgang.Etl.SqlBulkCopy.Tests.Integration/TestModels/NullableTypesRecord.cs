using System;
using System.ComponentModel.DataAnnotations.Schema;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;

/// <summary>
/// The nullable form of every supported column type, so <c>null</c> property
/// values reach a real <c>SqlBulkCopy</c> as <see cref="DBNull.Value"/> and land
/// as SQL <c>NULL</c> (#734).
/// </summary>
[Table("NullableTypes", Schema = "dbo")]
public sealed record NullableTypesRecord
{
    public int Id { get; init; }

    public bool? BoolValue { get; init; }

    public byte? ByteValue { get; init; }

    public char? CharValue { get; init; }

    public short? ShortValue { get; init; }

    public int? IntValue { get; init; }

    public long? LongValue { get; init; }

    public float? FloatValue { get; init; }

    public double? DoubleValue { get; init; }

    public decimal? DecimalValue { get; init; }

    public string? StringValue { get; init; }

    public byte[]? BytesValue { get; init; }

    public Guid? GuidValue { get; init; }

    public DateTime? DateTimeValue { get; init; }

    public DateTimeOffset? DateTimeOffsetValue { get; init; }

    public TimeSpan? TimeSpanValue { get; init; }

    public DateOnly? DateOnlyValue { get; init; }

    public TimeOnly? TimeOnlyValue { get; init; }

    public OrderStatus? StatusValue { get; init; }
}
