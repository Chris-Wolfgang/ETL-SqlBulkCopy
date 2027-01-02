using System.Linq;
using Microsoft.CodeAnalysis;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Generator;

/// <summary>
/// Drives <c>BulkCopyAccessorGenerator</c> over in-memory source with
/// <c>CSharpGeneratorDriver</c>. Each test states an input shape, asserts the
/// output compilation (generated code included) has no errors and emits, and
/// checks which getters, enum converters and descriptor the generator produced
/// (#734). Shapes that once produced code that did not compile are covered here
/// directly, rather than only by a fixture compiled into Tests.Unit.
/// </summary>
public class BulkCopyAccessorGeneratorDriverTests
{
    private const string Usings = @"
using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations.Schema;
using Wolfgang.Etl.SqlBulkCopy;
";



    [Fact]
    public void Generator_when_type_has_supported_columns_emits_getters_and_descriptor()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
[Table(""Widgets"", Schema = ""sales"")]
public sealed class Widget
{
    public int Id { get; set; }

    [Column(""WidgetName"")]
    public string Name { get; set; } = string.Empty;

    public decimal? Price { get; set; }

    public byte[] Payload { get; set; } = Array.Empty<byte>();

    [NotMapped]
    public string Ignored { get; set; } = string.Empty;
}"
        );

        run.AssertCompilesCleanly();
        var generated = run.For("global::Probe.Widget")!;
        Assert.Equal(new[] { "Id", "Name", "Price", "Payload", "Ignored" }, generated.RegisteredGetters);
        Assert.True(generated.HasDescriptor);
        Assert.Equal
        (
            new[] { ("Id", "Id"), ("Name", "WidgetName"), ("Price", "Price"), ("Payload", "Payload") },
            generated.DescriptorColumns
        );
        Assert.Empty(generated.DescriptorSkippedProperties);
    }



    [Fact]
    public void Generator_when_type_is_a_struct_emits_getters_and_descriptor()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
public struct Point
{
    public int X { get; set; }

    public int Y { get; set; }
}"
        );

        run.AssertCompilesCleanly();
        var generated = run.For("global::Probe.Point")!;
        Assert.Equal(new[] { "X", "Y" }, generated.RegisteredGetters);
        Assert.Equal(new[] { ("X", "X"), ("Y", "Y") }, generated.DescriptorColumns);
    }



    [Fact]
    public void Generator_when_type_derives_from_a_base_class_emits_inherited_getters_without_descriptor()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

public class EntityBase
{
    public int Id { get; set; }

    internal int Version { get; set; }
}

[BulkCopyable]
public sealed class Customer : EntityBase
{
    public string Name { get; set; } = string.Empty;
}"
        );

        run.AssertCompilesCleanly();
        var generated = run.For("global::Probe.Customer")!;
        // The base class is in the same assembly, so its internal getter is reachable.
        Assert.Equal(new[] { "Name", "Id", "Version" }, generated.RegisteredGetters);
        // A type that inherits mapped properties falls back to the reflection map.
        Assert.False(generated.HasDescriptor);
    }



    [Fact]
    public void Generator_when_base_class_in_another_assembly_has_internal_getters_skips_them()
    {
        // #704 / #739: the generator emitted getters for a foreign assembly's internal and
        // protected internal properties, and the consumer build failed with CS0122.
        var baseLibrary = GeneratorHarness.CompileLibrary
        (
            "BaseLibrary",
            @"
namespace BaseLib;

public class EntityBase
{
    public int Id { get; set; }

    internal int Version { get; set; }

    protected internal string Tag { get; set; } = string.Empty;
}"
        );

        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
public sealed class Customer : BaseLib.EntityBase
{
    public string Name { get; set; } = string.Empty;
}",
            baseLibrary
        );

        run.AssertCompilesCleanly();
        Assert.Equal(new[] { "Name", "Id" }, run.For("global::Probe.Customer")!.RegisteredGetters);
    }



    [Fact]
    public void Generator_when_type_is_file_local_generates_nothing()
    {
        // #704 / #739: the generated file named a file-local type it cannot see (CS0234).
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
file sealed class Hidden
{
    public int Id { get; set; }
}

file static class Container
{
    [BulkCopyable]
    public sealed class NestedInFileLocal
    {
        public int Id { get; set; }
    }
}"
        );

        run.AssertCompilesCleanly();
        Assert.Empty(run.GeneratedTrees);
    }



    [Fact]
    public void Generator_when_enum_is_nested_in_multi_arity_generic_emits_its_converter()
    {
        // #705 / #740: the converter entry was split on ',', which the enum's name
        // ("Outer<int, string>.Kind") contains; the generator threw (CS8785).
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

public static class Outer<T1, T2>
{
    public enum Kind : short
    {
        A,
        B,
    }
}

[BulkCopyable]
public sealed class Row
{
    public int Id { get; set; }

    public Outer<int, string>.Kind Kind { get; set; }

    public Outer<int, string>.Kind? MaybeKind { get; set; }
}"
        );

        run.AssertCompilesCleanly();
        var generated = run.For("global::Probe.Row")!;
        Assert.Equal(new[] { "global::Probe.Outer<int, string>.Kind" }, generated.RegisteredEnumConverters);
        Assert.Equal
        (
            new[] { ("Id", "Id"), ("Kind", "Kind"), ("MaybeKind", "MaybeKind") },
            generated.DescriptorColumns
        );
    }



    [Fact]
    public void Generator_when_column_name_has_control_characters_emits_escaped_literals()
    {
        // #705 / #740: a [Column] name with a newline was written raw into a string literal.
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
public sealed class Escapes
{
    [Column(""line1\nline2"")]
    public int First { get; set; }

    [Column(""tab\tquote\""back\\slash"")]
    public int Second { get; set; }
}"
        );

        run.AssertCompilesCleanly();
        Assert.Equal
        (
            new[] { ("First", "line1\nline2"), ("Second", "tab\tquote\"back\\slash") },
            run.For("global::Probe.Escapes")!.DescriptorColumns
        );
    }



    [Fact]
    public void Generator_when_column_name_has_a_model_separator_character_falls_back_to_reflection()
    {
        // U+001F is one of the separators of the generator's internal string model, so the
        // name cannot travel through it: getters are still emitted, the descriptor is not.
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
public sealed class Separated
{
    [Column(""a\u001Fb"")]
    public int Value { get; set; }
}"
        );

        run.AssertCompilesCleanly();
        var generated = run.For("global::Probe.Separated")!;
        Assert.Equal(new[] { "Value" }, generated.RegisteredGetters);
        Assert.False(generated.HasDescriptor);
    }



    [Fact]
    public void Generator_when_properties_have_unsupported_types_reports_them_as_skipped()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

public enum Huge : ulong
{
    Max = ulong.MaxValue,
}

[BulkCopyable]
public sealed class Mixed
{
    public int Id { get; set; }

    public Uri? Link { get; set; }

    public List<int> Numbers { get; set; } = new();

    public Huge Size { get; set; }
}"
        );

        run.AssertCompilesCleanly();
        var generated = run.For("global::Probe.Mixed")!;
        Assert.Equal(new[] { ("Id", "Id") }, generated.DescriptorColumns);
        Assert.Equal(new[] { "Link", "Numbers", "Size" }, generated.DescriptorSkippedProperties);
    }



    [Fact]
    public void Generator_when_child_collection_type_is_BulkCopyable_emits_nested_table_descriptor()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
public sealed class Order
{
    public int OrderId { get; set; }

    public IList<OrderLine> Lines { get; set; } = new List<OrderLine>();
}

[BulkCopyable]
public sealed class OrderLine
{
    public int OrderId { get; set; }

    public string Sku { get; set; } = string.Empty;
}"
        );

        run.AssertCompilesCleanly();
        var order = run.For("global::Probe.Order")!;
        Assert.Equal(new[] { ("OrderId", "OrderId") }, order.DescriptorColumns);
        Assert.Equal(new[] { "Lines" }, order.DescriptorNestedTables);
        Assert.True(run.For("global::Probe.OrderLine")!.HasDescriptor);
    }



    [Fact]
    public void Generator_when_child_collection_type_is_not_BulkCopyable_emits_no_parent_descriptor()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
public sealed class Order
{
    public int OrderId { get; set; }

    public IList<OrderLine> Lines { get; set; } = new List<OrderLine>();
}

public sealed class OrderLine
{
    public int OrderId { get; set; }
}"
        );

        run.AssertCompilesCleanly();
        var order = run.For("global::Probe.Order")!;
        Assert.Equal(new[] { "OrderId", "Lines" }, order.RegisteredGetters);
        Assert.False(order.HasDescriptor);
    }



    [Fact]
    public void Generator_when_getter_is_private_skips_it_and_the_descriptor()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
public sealed class Guarded
{
    public int Id { get; set; }

    public int Secret { private get; set; }
}"
        );

        run.AssertCompilesCleanly();
        var generated = run.For("global::Probe.Guarded")!;
        Assert.Equal(new[] { "Id" }, generated.RegisteredGetters);
        Assert.False(generated.HasDescriptor);
    }



    [Fact]
    public void A_type_with_obsolete_columns_gets_generated_code_without_warnings()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
public sealed class Legacy
{
    public int Id { get; set; }

    [Obsolete]
    public string Bare { get; set; } = string.Empty;

    [Obsolete(""Use Id."")]
    public string Old { get; set; } = string.Empty;

    [Obsolete(""Use Id."", DiagnosticId = ""PROBE001"")]
    public string Custom { get; set; } = string.Empty;
}"
        );

        run.AssertCompilesCleanly();
        var generated = run.For("global::Probe.Legacy")!;
        Assert.Equal(new[] { "Id", "Bare", "Old", "Custom" }, generated.RegisteredGetters);
        Assert.True(generated.HasDescriptor);
        Assert.Empty(run.Output.GetDiagnostics().Where(d => d.Severity >= DiagnosticSeverity.Warning));
    }



    [Fact]
    public void A_column_that_is_an_obsolete_error_is_left_to_reflection()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
public sealed class Retired
{
    public int Id { get; set; }

    [Obsolete(""Gone."", true)]
    public string Gone { get; set; } = string.Empty;

    public string GoneGetter { [Obsolete(""Gone."", true)] get; set; } = string.Empty;

    [Obsolete(""Still readable."", false)]
    public string Old { get; set; } = string.Empty;
}"
        );

        run.AssertCompilesCleanly();
        var generated = run.For("global::Probe.Retired")!;
        Assert.Equal(new[] { "Id", "Old" }, generated.RegisteredGetters);
        Assert.False(generated.HasDescriptor);
    }



    [Fact]
    public void Generator_when_type_is_generic_or_private_nested_generates_nothing()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

[BulkCopyable]
public sealed class Generic<T>
{
    public int Id { get; set; }
}

public static class Holder
{
    [BulkCopyable]
    private sealed class PrivateNested
    {
        public int Id { get; set; }
    }
}"
        );

        run.AssertCompilesCleanly();
        Assert.Empty(run.GeneratedTrees);
    }



    [Fact]
    public void Generator_when_type_is_nested_in_a_public_class_emits_getters()
    {
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Probe;

public static class Holder
{
    [BulkCopyable]
    public sealed class Inner
    {
        public int Id { get; set; }

        public string @class { get; set; } = string.Empty;
    }
}"
        );

        run.AssertCompilesCleanly();
        Assert.Equal(new[] { "Id", "class" }, run.For("global::Probe.Holder.Inner")!.RegisteredGetters);
    }



    [Fact]
    public void Generator_when_type_names_mangle_to_the_same_identifier_keeps_them_apart()
    {
        // Ns.A_B and Ns_A.B both flatten to Ns_A_B; the generated class and hint names must
        // still differ, or the two generated files collide.
        var run = GeneratorHarness.Run
        (
            Usings + @"
namespace Ns
{
    [BulkCopyable]
    public sealed class A_B
    {
        public int Id { get; set; }
    }
}

namespace Ns_A
{
    [BulkCopyable]
    public sealed class B
    {
        public int Id { get; set; }
    }
}"
        );

        run.AssertCompilesCleanly();
        Assert.Equal(2, run.GeneratedTrees.Count);
        Assert.NotNull(run.For("global::Ns.A_B"));
        Assert.NotNull(run.For("global::Ns_A.B"));
    }
}
