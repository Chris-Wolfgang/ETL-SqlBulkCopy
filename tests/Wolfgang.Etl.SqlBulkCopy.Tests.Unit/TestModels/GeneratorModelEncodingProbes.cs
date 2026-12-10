using System.ComponentModel.DataAnnotations.Schema;
using System.Diagnostics.CodeAnalysis;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;

// Probes for #705: shapes the generator's delimiter-joined model used to break.

[ExcludeFromCodeCoverage]
[SuppressMessage("Design", "CA1034:Nested types should not be visible", Justification = "The nested enum is the shape under test.")]
[SuppressMessage("Major Code Smell", "S2326:Unused type parameters should be removed", Justification = "Two type arguments put a comma in the nested type's name, the shape under test.")]
// ReSharper disable UnusedTypeParameter -- both of the two type arguments put a comma in the nested type's name, the shape under test.
public sealed class GenericEnumOuter<TA, TB>
{
    public enum Kind
    {
        A,
        B,
    }
}
// ReSharper restore UnusedTypeParameter



[BulkCopyable]
[ExcludeFromCodeCoverage]
public sealed class GenericNestedEnumProbe
{
    public int Id { get; set; }

    public GenericEnumOuter<int, string>.Kind Kind { get; set; }
}



[BulkCopyable]
[ExcludeFromCodeCoverage]
public sealed class ControlCharacterColumnProbe
{
    [Column("line1\nline2")]
    public int Id { get; set; }

    [Column("tab\tquote\"back\\slash")]
    public int Other { get; set; }
}



[BulkCopyable]
[ExcludeFromCodeCoverage]
public sealed class SeparatorCharacterColumnProbe
{
    [Column("unit\u001Fseparator")]
    public int Id { get; set; }
}



[BulkCopyable]
[ExcludeFromCodeCoverage]
[Table("group\u001Cseparator")]
public sealed class SeparatorCharacterTableProbe
{
    public int Id { get; set; }
}
