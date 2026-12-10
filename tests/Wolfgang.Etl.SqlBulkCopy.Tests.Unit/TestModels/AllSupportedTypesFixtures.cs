using System;
using System.Diagnostics.CodeAnalysis;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;

// #734: one property of every supported column type (and its Nullable<T> form), so the
// generator's IsSupportedColumnType list and TypeMap.SupportedColumnTypes cannot drift apart
// unnoticed: a type dropped from one list shows up as a skipped property on one side only.

[BulkCopyable]
[ExcludeFromCodeCoverage]
public sealed class BulkCopyableAllTypesFixture
{
    public bool Bool { get; set; }
    public byte Byte { get; set; }
    public char Char { get; set; }
    public short Short { get; set; }
    public int Int { get; set; }
    public long Long { get; set; }
    public float Float { get; set; }
    public double Double { get; set; }
    public decimal Decimal { get; set; }
    public string String { get; set; } = string.Empty;
    public byte[] Bytes { get; set; } = Array.Empty<byte>();
    public Guid Guid { get; set; }
    public DateTime DateTime { get; set; }
    public DateTimeOffset DateTimeOffset { get; set; }
    public TimeSpan TimeSpan { get; set; }
    public bool? NullableBool { get; set; }
    public byte? NullableByte { get; set; }
    public char? NullableChar { get; set; }
    public short? NullableShort { get; set; }
    public int? NullableInt { get; set; }
    public long? NullableLong { get; set; }
    public float? NullableFloat { get; set; }
    public double? NullableDouble { get; set; }
    public decimal? NullableDecimal { get; set; }
    public Guid? NullableGuid { get; set; }
    public DateTime? NullableDateTime { get; set; }
    public DateTimeOffset? NullableDateTimeOffset { get; set; }
    public TimeSpan? NullableTimeSpan { get; set; }
#if NET6_0_OR_GREATER
    public DateOnly DateOnly { get; set; }
    public TimeOnly TimeOnly { get; set; }
    public DateOnly? NullableDateOnly { get; set; }
    public TimeOnly? NullableTimeOnly { get; set; }
#endif
}



/// <summary>Reflection-path twin of <see cref="BulkCopyableAllTypesFixture"/>.</summary>
[ExcludeFromCodeCoverage]
public sealed class PlainAllTypesFixture
{
    public bool Bool { get; set; }
    public byte Byte { get; set; }
    public char Char { get; set; }
    public short Short { get; set; }
    public int Int { get; set; }
    public long Long { get; set; }
    public float Float { get; set; }
    public double Double { get; set; }
    public decimal Decimal { get; set; }
    public string String { get; set; } = string.Empty;
    public byte[] Bytes { get; set; } = Array.Empty<byte>();
    public Guid Guid { get; set; }
    public DateTime DateTime { get; set; }
    public DateTimeOffset DateTimeOffset { get; set; }
    public TimeSpan TimeSpan { get; set; }
    public bool? NullableBool { get; set; }
    public byte? NullableByte { get; set; }
    public char? NullableChar { get; set; }
    public short? NullableShort { get; set; }
    public int? NullableInt { get; set; }
    public long? NullableLong { get; set; }
    public float? NullableFloat { get; set; }
    public double? NullableDouble { get; set; }
    public decimal? NullableDecimal { get; set; }
    public Guid? NullableGuid { get; set; }
    public DateTime? NullableDateTime { get; set; }
    public DateTimeOffset? NullableDateTimeOffset { get; set; }
    public TimeSpan? NullableTimeSpan { get; set; }
#if NET6_0_OR_GREATER
    public DateOnly DateOnly { get; set; }
    public TimeOnly TimeOnly { get; set; }
    public DateOnly? NullableDateOnly { get; set; }
    public TimeOnly? NullableTimeOnly { get; set; }
#endif
}
