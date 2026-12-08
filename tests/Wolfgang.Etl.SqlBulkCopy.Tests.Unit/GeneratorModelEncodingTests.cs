// The generator tests run on NET5_0_OR_GREATER only, like GeneratorAccessibilityTests.
#if NET5_0_OR_GREATER
using System.Linq;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Xunit;
#endif

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// #705: an enum nested in a multi-arity generic type and a <c>[Column]</c> name with
/// control characters used to make the generator emit code that did not compile. This
/// test project compiling at all is the main regression check; the tests confirm the
/// generated registrations carry the right values.
/// </summary>
public class GeneratorModelEncodingTests
{
#if NET5_0_OR_GREATER
    [Fact]
    public void Enum_nested_in_a_multi_arity_generic_type_gets_a_generated_converter()
    {
        var registered = GeneratedAccessorRegistry.TryGetEnumConverter
        (
            typeof(GenericEnumOuter<int, string>.Kind),
            out var converter
        );

        Assert.True(registered);
        Assert.Equal(1, converter(GenericEnumOuter<int, string>.Kind.B));
    }



    [Fact]
    public void Column_names_with_control_characters_reach_the_generated_descriptor_unchanged()
    {
        Assert.True(GeneratedTypeMapRegistry.TryGet(typeof(ControlCharacterColumnProbe), out var descriptor));

        Assert.Equal
        (
            new[] { "line1\nline2", "tab\tquote\"back\\slash" },
            descriptor.Columns.Select(c => c.ColumnName)
        );
    }



    [Theory]
    [InlineData(typeof(SeparatorCharacterColumnProbe))]
    [InlineData(typeof(SeparatorCharacterTableProbe))]
    public void Name_containing_a_model_separator_character_falls_back_to_the_reflection_map(System.Type type)
    {
        Assert.False(GeneratedTypeMapRegistry.TryGet(type, out _));
        Assert.Equal("Id", Assert.Single(TypeMap.Create(type).Columns).PropertyName);
    }
#endif
}
