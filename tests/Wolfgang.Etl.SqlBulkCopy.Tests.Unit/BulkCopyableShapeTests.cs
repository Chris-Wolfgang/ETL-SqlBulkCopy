// The generator tests run on NET5_0_OR_GREATER only, like GeneratorAccessibilityTests.
#if NET5_0_OR_GREATER
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Wolfgang.Etl.TestKit.Xunit;
using Xunit;
#endif

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// #734: a <c>[BulkCopyable]</c> struct and a <c>[BulkCopyable]</c> class with a base class,
/// end to end: what the generator registers, the map that results, and the values written.
/// </summary>
public class BulkCopyableShapeTests
{
#if NET5_0_OR_GREATER
    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask;
    }



    [Fact]
    public async Task BulkCopyable_struct_gets_a_descriptor_and_its_values_are_written()
    {
        Assert.True(GeneratedTypeMapRegistry.TryGet(typeof(BulkCopyableStructFixture), out _));

        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<BulkCopyableStructFixture>(factory, new ManualProgressTimer(), logger: null);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new BulkCopyableStructFixture { Id = 1, Name = "a" } }));

        Assert.Equal
        (
            new object?[] { 1, "a" },
            Assert.Single(Assert.Single(factory.CreatedWrappers).Rows)
        );
    }



    [Fact]
    public async Task BulkCopyable_derived_class_falls_back_to_reflection_and_writes_inherited_values()
    {
        // A type that inherits mapped properties gets generated getters (the base walk)
        // but no descriptor (InheritsMappedProperty), so the reflection path builds the map.
        Assert.False(GeneratedTypeMapRegistry.TryGet(typeof(BulkCopyableDerivedFixture), out _));
        Assert.True(GeneratedAccessorRegistry.TryGetGetter(typeof(BulkCopyableDerivedFixture), nameof(InheritedGetterBaseProbe.Inherited), out _));
        Assert.True(GeneratedAccessorRegistry.TryGetGetter(typeof(BulkCopyableDerivedFixture), nameof(BulkCopyableDerivedFixture.Own), out _));

        var factory = new FakeSqlBulkCopyWrapperFactory();
        var sut = new SqlBulkCopyLoader<BulkCopyableDerivedFixture>(factory, new ManualProgressTimer(), logger: null);

        await sut.LoadAsync(ToAsyncEnumerableAsync(new[] { new BulkCopyableDerivedFixture { Inherited = 7, Own = 8 } }));

        var wrapper = Assert.Single(factory.CreatedWrappers);
        var row = Assert.Single(wrapper.Rows);
        var values = wrapper.ColumnMappings
            .Select((mapping, index) => (mapping.Source, Value: row[index]))
            .OrderBy(pair => pair.Source, System.StringComparer.Ordinal)
            .ToArray();
        Assert.Equal
        (
            new[] { ("Inherited", (object?)7), ("Own", (object?)8) },
            values
        );
    }
#endif
}
