using System;
using System.IO;
using System.Reflection;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Generator;

/// <summary>
/// Generated descriptors are registered by a module initializer, which the runtime runs only
/// when something in that assembly executes. Mapping a type from an assembly nothing has used
/// yet must still find them (#857).
/// </summary>
public class ModuleInitializerTests
{
    private static Type LoadUnusedRecordType(string typeName)
    {
        var run = GeneratorHarness.Run
        (
            $@"
using System;
using Wolfgang.Etl.SqlBulkCopy;
namespace Probe;

[BulkCopyable]
public sealed class {typeName}
{{
    public string Reader => Environment.StackTrace;
}}"
        );

        using var stream = new MemoryStream();
        Assert.True(run.Output.Emit(stream).Success);

        return Assembly.Load(stream.ToArray()).GetType($"Probe.{typeName}", throwOnError: true)!;
    }



    [Fact]
    public void Mapping_a_type_from_an_assembly_that_has_not_run_uses_its_generated_descriptor()
    {
        var type = LoadUnusedRecordType("Untouched");
        Assert.False(GeneratedTypeMapRegistry.TryGet(type, out _), "The module initializer ran before the map was built, so this test proves nothing.");

        var map = TypeMap.Create(type);

        // Both paths build an equal map, and building one by reflection ends up running the
        // initializer as well. What differs is who reads the column: the record reports its own
        // call stack, which names the generated accessor class only on the generated path.
        var reader = (string)Assert.Single(map.Columns).GetValue(Activator.CreateInstance(type)!)!;
        Assert.Contains("BulkCopyAccessors_", reader, StringComparison.Ordinal);
    }
}
