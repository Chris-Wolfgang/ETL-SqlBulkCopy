using System;
using System.ComponentModel.DataAnnotations.Schema;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;

/// <summary>
/// One non-nullable property of every supported column type that the original
/// <see cref="WidgetRecord"/> does not cover, so each SqlClient conversion runs
/// against a real <c>SqlBulkCopy</c> (#734).
/// </summary>
[Table("AllTypes", Schema = "dbo")]
public sealed record AllTypesRecord
{
    public int Id { get; init; }

    public bool BoolValue { get; init; }

    public byte ByteValue { get; init; }

    public char CharValue { get; init; }

    public short ShortValue { get; init; }

    public long LongValue { get; init; }

    public float FloatValue { get; init; }

    public double DoubleValue { get; init; }

    public decimal DecimalValue { get; init; }

    public string StringValue { get; init; } = string.Empty;

    public byte[] BytesValue { get; init; } = Array.Empty<byte>();

    public Guid GuidValue { get; init; }

    public DateTime DateTimeValue { get; init; }

    public DateTimeOffset DateTimeOffsetValue { get; init; }

    public TimeSpan TimeSpanValue { get; init; }

    public DateOnly DateOnlyValue { get; init; }

    public TimeOnly TimeOnlyValue { get; init; }
}
