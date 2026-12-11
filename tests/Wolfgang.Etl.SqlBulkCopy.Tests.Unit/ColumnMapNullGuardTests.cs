using System;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// Covers the argument guards of the generated-code <see cref="ColumnMap"/> constructor.
/// Generated code never passes null, so no other test reaches these throws; Stryker
/// reported their four statement mutants as NoCoverage (issue #414). Each test nulls one
/// argument and pins the parameter name, so dropping or reordering a guard fails a test.
/// </summary>
public class ColumnMapNullGuardTests
{
    [Fact]
    public void Constructor_when_declaringType_is_null_throws_ArgumentNullException()
    {
        var ex = Assert.Throws<ArgumentNullException>
        (
            () => new ColumnMap(null!, "Id", "Id", typeof(int), isNullable: false, ordinal: 0)
        );

        Assert.Equal("declaringType", ex.ParamName);
    }



    [Fact]
    public void Constructor_when_propertyName_is_null_throws_ArgumentNullException()
    {
        var ex = Assert.Throws<ArgumentNullException>
        (
            () => new ColumnMap(typeof(ColumnMapNullGuardTests), null!, "Id", typeof(int), isNullable: false, ordinal: 0)
        );

        Assert.Equal("propertyName", ex.ParamName);
    }



    [Fact]
    public void Constructor_when_columnName_is_null_throws_ArgumentNullException()
    {
        var ex = Assert.Throws<ArgumentNullException>
        (
            () => new ColumnMap(typeof(ColumnMapNullGuardTests), "Id", null!, typeof(int), isNullable: false, ordinal: 0)
        );

        Assert.Equal("columnName", ex.ParamName);
    }



    [Fact]
    public void Constructor_when_clrType_is_null_throws_ArgumentNullException()
    {
        var ex = Assert.Throws<ArgumentNullException>
        (
            () => new ColumnMap(typeof(ColumnMapNullGuardTests), "Id", "Id", null!, isNullable: false, ordinal: 0)
        );

        Assert.Equal("clrType", ex.ParamName);
    }
}
