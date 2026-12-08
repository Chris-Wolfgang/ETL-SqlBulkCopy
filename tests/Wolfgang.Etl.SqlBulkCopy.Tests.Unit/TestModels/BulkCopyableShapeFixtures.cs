using System.Diagnostics.CodeAnalysis;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;

// #734: [BulkCopyable] shapes that had no fixture: a struct (a record struct, for value equality), and a class deriving from a
// base class (the InheritsMappedProperty fallback and the base walk in GetGeneratedProperties).

[BulkCopyable]
[ExcludeFromCodeCoverage]
public record struct BulkCopyableStructFixture
{
    public int Id { get; set; }

    public string Name { get; set; }
}



[BulkCopyable]
[ExcludeFromCodeCoverage]
public sealed class BulkCopyableDerivedFixture : InheritedGetterBaseProbe
{
    public int Own { get; set; }
}
