namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;

/// <summary>
/// A <c>[BulkCopyable]</c> probe whose registered getter
/// <see cref="BulkCopyAccessorGeneratorTests"/> replaces. Keep it out of other tests:
/// <c>GeneratedAccessorRegistry</c> is process-wide.
/// </summary>
[BulkCopyable]
public sealed class BulkCopyableGetterProbe
{
    public int Id { get; set; }
}
