// The generator tests run on NET5_0_OR_GREATER only, like GeneratorAccessibilityTests.
#if NET5_0_OR_GREATER
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using Xunit;
#endif

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// #704: a <c>file</c>-local <c>[BulkCopyable]</c> type cannot be named from the generated
/// <c>.g.cs</c> file. The generator used to emit an accessor for it anyway, which broke the
/// build (CS0234); this file compiling at all is the main regression check. The generator now
/// skips the type and the reflection path maps it.
/// </summary>
public class GeneratorFileLocalTypeTests
{
#if NET5_0_OR_GREATER
    [Fact]
    public void File_local_BulkCopyable_type_gets_no_generated_accessor_or_descriptor()
    {
        Assert.False(GeneratedAccessorRegistry.TryGetGetter(typeof(FileLocalProbe), "Id", out _));
        Assert.False(GeneratedTypeMapRegistry.TryGet(typeof(FileLocalProbe), out _));
    }



    [Fact]
    public void File_local_BulkCopyable_type_is_mapped_by_the_reflection_path()
    {
        var map = TypeMap.Create(typeof(FileLocalProbe));

        Assert.Equal
        (
            new[] { "Id", "Name" },
            map.Columns.Select(c => c.PropertyName)
        );
    }
#endif
}



#if NET5_0_OR_GREATER
[BulkCopyable]
[ExcludeFromCodeCoverage]
file sealed class FileLocalProbe
{
    // ReSharper disable once UnusedMember.Local -- read by reflection (TypeMap.Create) in the test above.
    public int Id { get; set; }

    // ReSharper disable once UnusedMember.Local -- read by reflection (TypeMap.Create) in the test above.
    public string Name { get; set; } = string.Empty;
}
#endif
