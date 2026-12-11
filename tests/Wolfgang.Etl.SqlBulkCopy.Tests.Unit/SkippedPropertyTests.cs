using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Wolfgang.Etl.TestKit.Xunit;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// #601 / #658: a public readable, non-<c>[NotMapped]</c> property whose type is not a
/// supported column type makes building the map throw, naming the type and the properties,
/// on both the reflection and the generated path.
/// </summary>
public class SkippedPropertyTests
{
    private const string PlainFixtureMessage =
        "Type 'PlainSkippedPropertyFixture' has properties whose type is not a supported column type: " +
        "Counter, Link, Numbers. Mark them [NotMapped] to exclude them, or change them to a supported type.";



    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }



    [Fact]
    public void Create_when_a_property_type_is_unsupported_throws_naming_the_type_and_properties()
    {
        // [NotMapped] IgnoredLink is not named: an explicit opt-out is not an error.
        var ex = Assert.Throws<InvalidOperationException>(() => TypeMap.Create(typeof(PlainSkippedPropertyFixture)));

        Assert.Equal(PlainFixtureMessage, ex.Message);
    }



    [Fact]
    public void Create_when_type_is_NotMapped_does_not_throw_for_its_unsupported_property()
    {
        // A [NotMapped] container's properties are never columns, so its uint is not an error.
        var map = TypeMap.Create(typeof(NotMappedContainerWithScalar));

        Assert.False(map.IsMappedToTable);
    }



    [Fact]
    public void Create_when_a_nested_child_type_has_an_unsupported_property_throws_naming_the_child()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => TypeMap.Create(typeof(SkippedPropertyParent)));

        Assert.StartsWith
        (
            "Type 'SkippedPropertyChild' has properties whose type is not a supported column type: Big.",
            ex.Message,
            StringComparison.Ordinal
        );
    }



    [Fact]
    public void Create_records_the_record_type()
    {
        var map = TypeMap.Create(typeof(TestRecord));

        Assert.Equal(typeof(TestRecord), map.RecordType);
    }



    [Fact]
    public void GeneratedTypeDescriptor_four_argument_constructor_has_no_skipped_properties()
    {
        var descriptor = new GeneratedTypeDescriptor
        (
            schemaName: null,
            tableName: "T",
            Array.Empty<GeneratedColumnDescriptor>(),
            Array.Empty<GeneratedNestedTableDescriptor>()
        );

        Assert.Empty(descriptor.SkippedPropertyNames);
    }



    [Fact]
    public void GeneratedTypeDescriptor_when_skippedPropertyNames_is_null_throws_ArgumentNullException()
    {
        var ex = Assert.Throws<ArgumentNullException>
        (
            () => new GeneratedTypeDescriptor
            (
                schemaName: null,
                tableName: "T",
                Array.Empty<GeneratedColumnDescriptor>(),
                Array.Empty<GeneratedNestedTableDescriptor>(),
                skippedPropertyNames: null!
            )
        );

        Assert.Equal("skippedPropertyNames", ex.ParamName);
    }



    [Fact]
    public void GeneratedTypeDescriptor_keeps_the_supplied_skipped_property_names()
    {
        var names = new[] { "A", "B" };

        var descriptor = new GeneratedTypeDescriptor
        (
            schemaName: null,
            tableName: "T",
            Array.Empty<GeneratedColumnDescriptor>(),
            Array.Empty<GeneratedNestedTableDescriptor>(),
            names
        );

        Assert.Same(names, descriptor.SkippedPropertyNames);
    }



#if NET5_0_OR_GREATER
    [Fact]
    public void Generator_emits_the_skipped_property_names_in_the_descriptor()
    {
        Assert.True(GeneratedTypeMapRegistry.TryGet(typeof(BulkCopyableSkippedPropertyFixture), out var descriptor));

        Assert.Equal
        (
            new[] { "Counter", "Link", "Numbers" },
            descriptor.SkippedPropertyNames
        );
    }



    [Fact]
    public void Create_on_the_generated_path_throws_the_same_message_as_reflection()
    {
        var generated = Assert.Throws<InvalidOperationException>(() => TypeMap.Create(typeof(BulkCopyableSkippedPropertyFixture)));

        Assert.Equal
        (
            PlainFixtureMessage.Replace("PlainSkippedPropertyFixture", "BulkCopyableSkippedPropertyFixture"),
            generated.Message
        );
    }



    [Fact]
    public void Generator_emits_no_skipped_names_for_a_fully_mapped_type()
    {
        Assert.True(GeneratedTypeMapRegistry.TryGet(typeof(BulkCopyableFixture), out var descriptor));

        Assert.Empty(descriptor.SkippedPropertyNames);
    }
#endif



    [Fact]
    public async Task LoadAsync_when_a_property_type_is_unsupported_throws_before_writing_any_row()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<PlainSkippedPropertyFixture>(factory, new ManualProgressTimer());

        var ex = await Assert.ThrowsAsync<InvalidOperationException>
        (
            () => sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new PlainSkippedPropertyFixture { Id = 1 } }))
        );

        Assert.Equal(PlainFixtureMessage, ex.Message);
        Assert.Empty(factory.CreatedWrappers);
    }



    private static bool IsNoColumnsWarning(string entry)
    {
        return entry.IndexOf("has no column properties", StringComparison.Ordinal) >= 0;
    }



    [Fact]
    public async Task LoadAsync_when_a_mapped_type_has_only_nested_tables_logs_a_no_columns_warning()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var logger = new RecordingLogger();
        var sut = new SqlBulkCopyLoader<ColumnlessMappedEnvelope>(factory, new ManualProgressTimer(), logger: logger);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new ColumnlessMappedEnvelope() }));

        var warning = Assert.Single(logger.Entries, IsNoColumnsWarning);
        Assert.Equal
        (
            "Type 'ColumnlessMappedEnvelope' maps to table 'ColumnlessEnvelopes' but has no column properties, " +
            "only nested tables, so its rows are bulk-copied with no columns. Mark the type [NotMapped] if it " +
            "is only a container for its nested tables. This becomes an error in the next breaking release.",
            warning
        );
    }



    [Fact]
    public async Task LoadAsync_when_a_nested_columnless_type_appears_twice_logs_its_warning_once()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var logger = new RecordingLogger();
        var sut = new SqlBulkCopyLoader<ParentOfColumnlessEnvelopes>(factory, new ManualProgressTimer(), logger: logger);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new ParentOfColumnlessEnvelopes { Id = 1 } }));

        var warning = Assert.Single(logger.Entries, IsNoColumnsWarning);
        Assert.StartsWith("Type 'ColumnlessMappedEnvelope' maps to table", warning, StringComparison.Ordinal);
    }



    [Fact]
    public async Task LoadAsync_when_a_NotMapped_container_has_only_nested_tables_logs_no_no_columns_warning()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var logger = new RecordingLogger();
        var sut = new SqlBulkCopyLoader<NotMappedWithChildrenRecord>(factory, new ManualProgressTimer(), logger: logger);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new NotMappedWithChildrenRecord() }));

        Assert.DoesNotContain(logger.Entries, IsNoColumnsWarning);
    }



    [Fact]
    public async Task LoadAsync_when_a_mapped_type_has_columns_logs_no_no_columns_warning()
    {
        var factory = new FakeSqlBulkCopyWrapperFactory();
        var logger = new RecordingLogger();
        var sut = new SqlBulkCopyLoader<TestRecord>(factory, new ManualProgressTimer(), logger: logger);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new TestRecord { Id = 1, Name = "a" } }));

        Assert.DoesNotContain(logger.Entries, IsNoColumnsWarning);
    }
}
