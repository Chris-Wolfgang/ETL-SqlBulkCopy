using System;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// Second batch of <see cref="TypeMap"/> / <see cref="ColumnMap"/>
/// mutation-hardening tests (#163).
/// </summary>
public class TypeMapMutationHardeningTests2
{
    [Fact]
    public void Create_when_collection_element_type_is_NotMapped_rejects_the_collection()
    {
        // Pins the `pair.ElementType.GetCustomAttribute<NotMappedAttribute>() is null`
        // filter: a `true` mutant would map NotMappedChild as a child table, so the map
        // would build. Since #658 the excluded collection makes the map throw instead.
        var ex = Assert.Throws<InvalidOperationException>(() => TypeMap.Create(typeof(ParentWithNotMappedChildren)));

        Assert.Equal
        (
            "Type 'ParentWithNotMappedChildren' has properties whose type is not a supported column type: " +
            "Children. Mark them [NotMapped] to exclude them, or change them to a supported type.",
            ex.Message
        );
    }



    // The descriptor path exists only where module initializers run (NET5_0_OR_GREATER);
    // on older TFMs these would exercise the reflection path under a descriptor name (#731).
#if NET5_0_OR_GREATER
    [Fact]
    public void Create_from_descriptor_when_overrides_are_whitespace_falls_back_to_descriptor_names()
    {
        // BuildFromDescriptor resolves overrides with IsNullOrWhiteSpace: a
        // whitespace override must NOT win over the descriptor's own names.
        Assert.True(GeneratedTypeMapRegistry.TryGet(typeof(BulkCopyableFixture), out _));
        var whitespaceOverride = TypeMap.Create(typeof(BulkCopyableFixture), schemaName: "   ", tableName: "   ");
        var noOverride = TypeMap.Create(typeof(BulkCopyableFixture));

        Assert.Equal(noOverride.TableName, whitespaceOverride.TableName);
        Assert.Equal(noOverride.SchemaName, whitespaceOverride.SchemaName);
    }



    [Fact]
    public void Create_from_descriptor_when_overrides_are_provided_uses_the_overrides()
    {
        // The complementary direction: a real override must beat the descriptor,
        // so a conditional-to-false mutant (always descriptor) dies.
        var map = TypeMap.Create(typeof(BulkCopyableFixture), schemaName: "custom", tableName: "Overridden");

        Assert.Equal("Overridden", map.TableName);
        Assert.Equal("custom", map.SchemaName);
    }



    [Fact]
    public void Create_from_descriptor_is_mapped_to_table()
    {
        // Pins isMappedToTable: true on the descriptor path — a false mutant
        // makes QualifiedTableName throw.
        var map = TypeMap.Create(typeof(BulkCopyableFixture));

        Assert.True(map.IsMappedToTable);
        Assert.False(string.IsNullOrEmpty(map.QualifiedTableName));
    }
#endif
}
