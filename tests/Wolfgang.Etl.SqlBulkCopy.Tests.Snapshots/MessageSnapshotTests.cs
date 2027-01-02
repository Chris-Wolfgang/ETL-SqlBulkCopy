using System.ComponentModel.DataAnnotations;
using System.ComponentModel.DataAnnotations.Schema;
using System.Globalization;
using System.Runtime.CompilerServices;
// ReSharper disable RedundantUsingDirective -- Verifier.DerivePathInfo /
// Verifier.Verify (VerifyXunit) and [Fact] (Xunit) are used below; InspectCode
// is TFM-blind and mis-flags these on the modern-TFM view.
using VerifyXunit;
using Xunit;
// ReSharper restore RedundantUsingDirective

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Snapshots;

// ReSharper disable UnusedMember.Local -- probe types (Customer, BracketedTable,
// NoTableAttribute, Validatable) below expose properties consumed by TypeMap /
// SqlBulkCopyValidationException via reflection or attribute construction,
// not from source in this file. Scoped to the whole file.

// ReSharper disable UnusedAutoPropertyAccessor.Local -- same rationale as above.

/// <summary>
/// Snapshot coverage for three pieces of text the library renders: qualified table names,
/// column mappings with their values, and the message of
/// <see cref="SqlBulkCopyValidationException"/>.
/// </summary>
/// <remarks>
/// <para>
/// These are outputs a targeted assertion tends to under-specify: a <c>Contains</c> check
/// passes even if the identifier quoting or schema qualification silently changes, while a
/// snapshot pins the whole string.
/// </para>
/// <para>
/// Not covered here: the pre-action <c>DELETE</c> / <c>TRUNCATE</c> command text (pinned by the
/// unit suite's <c>PreActionNestedTableTests</c>), the mapping exception messages (unit suite)
/// and the source generator's output (Tests.Generator).
/// </para>
/// </remarks>
public class MessageSnapshotTests
{
    // Redirect Verify's snapshot files into Snapshots/ per the #92 AC.
    //
    // Internal (not public) so xUnit1013 does not flag it as an unmarked test
    // method. Mirrors ETL-DbClient.Tests.Snapshots, including the reason it
    // ignores Verify's own `sourceFile` ([CallerFilePath]) argument: CI sets
    // ContinuousIntegrationBuild + <PathMap>, which rewrites embedded source
    // paths to a fictional `/_/...` root, and Directory.CreateDirectory would
    // then fail trying to create `/_` under the filesystem root.
    // AppContext.BaseDirectory is the real runtime output directory and is
    // never rewritten by PathMap.
    [ModuleInitializer]
    internal static void Init() => Verifier.DerivePathInfo
    (
        (_, _, type, method) => new PathInfo
        (
            directory: Path.Combine(ResolveProjectDirectory(AppContext.BaseDirectory), "Snapshots"),
            typeName: type.Name,
            methodName: method.Name
        )
    );



    private static string ResolveProjectDirectory(string startDirectory)
    {
        for (var dir = new DirectoryInfo(startDirectory); dir != null; dir = dir.Parent)
        {
            if (dir.GetFiles("*.csproj").Length > 0)
            {
                return dir.FullName;
            }
        }

        throw new InvalidOperationException
        (
            $"Could not locate the Tests.Snapshots project directory by walking up from '{startDirectory}'."
        );
    }



    [Fact]
    public void ResolveProjectDirectory_when_no_ancestor_holds_a_csproj_throws_InvalidOperationException()
    {
        // A fresh directory under the temp root has no *.csproj anywhere above
        // it, so the walk reaches the filesystem root.
        var orphan = Directory.CreateDirectory(Path.Combine(Path.GetTempPath(), Path.GetRandomFileName()));

        try
        {
            var ex = Assert.Throws<InvalidOperationException>(() => ResolveProjectDirectory(orphan.FullName));

            Assert.Contains(orphan.FullName, ex.Message, StringComparison.Ordinal);
        }
        finally
        {
            orphan.Delete();
        }
    }



    [Table("Customers", Schema = "dbo")]
    private sealed class Customer
    {
        public int Id { get; set; }

        public string Name { get; set; } = string.Empty;
    }



    [Table("Weird]Name")]
    private sealed class BracketedTable
    {
        public int Id { get; set; }
    }



    private sealed class NoTableAttribute
    {
        public int Id { get; set; }
    }



    private sealed class Validatable
    {
        public int Id { get; set; }

        [Required]
        public string Name { get; set; } = string.Empty;

        [Range(1, 100)]
        public int Quantity { get; set; }
    }



    // The capital I is deliberate: Turkish casing rules turn it into a dotless i.
    private sealed class InvoiceItem
    {
        public int Id { get; set; }
    }



    [Fact]
    public Task Qualified_table_names_render_consistently()
    {
        // Pins schema qualification, bracket quoting, and the ]]-escaping of a
        // bracket inside an identifier — the last of which is a SQL-injection-
        // adjacent detail that a Contains() assertion would not notice changing.
        var rendered = string.Join
        (
            Environment.NewLine,
            "with schema:      " + TypeMap.Create(typeof(Customer)).QualifiedTableName,
            "no schema:        " + TypeMap.Create(typeof(NoTableAttribute)).QualifiedTableName,
            "bracket in name:  " + TypeMap.Create(typeof(BracketedTable)).QualifiedTableName,
            "schema override:  " + TypeMap.Create(typeof(Customer), "other", "Renamed").QualifiedTableName
        );

        return Verifier.Verify(rendered);
    }



    [Fact]
    public Task Column_mappings_and_values_render_consistently()
    {
        // Pins the table/column naming each probe type maps to AND that every
        // column reads its own property — a swapped or dropped column changes
        // the rendered text.
        var rendered = string.Join
        (
            Environment.NewLine,
            RenderColumns(new Customer { Id = 1, Name = "Ada" }),
            RenderColumns(new NoTableAttribute { Id = 2 }),
            RenderColumns(new BracketedTable { Id = 3 }),
            RenderColumns(new Validatable { Id = 4, Name = "Bob", Quantity = 5 })
        );

        return Verifier.Verify(rendered);
    }



    private static string RenderColumns(object instance)
    {
        var map = TypeMap.Create(instance.GetType());

        return map.QualifiedTableName + ": " + string.Join
        (
            ", ",
            map.Columns.Select(column => $"{column.PropertyName}->{column.ColumnName}={column.GetValue(instance)}")
        );
    }



    [Fact]
    public Task Validation_exception_message_renders_consistently()
    {
        var results = new List<ValidationResult>
        {
            new("The Name field is required.", new[] { nameof(Validatable.Name) }),
            new("The field Quantity must be between 1 and 100.", new[] { nameof(Validatable.Quantity) })
        };

        var single = new SqlBulkCopyValidationException
        (
            new Validatable { Id = 1 },
            new List<ValidationResult> { results[0] }
        );

        var multiple = new SqlBulkCopyValidationException(new Validatable { Id = 2 }, results);

        // Both arities: the message pluralizes, and pluralization is exactly the
        // kind of formatting that drifts unnoticed.
        var rendered = string.Join
        (
            Environment.NewLine,
            "one failure:   " + single.Message,
            "two failures:  " + multiple.Message
        );

        return Verifier.Verify(rendered);
    }



    [Fact]
    public Task Validation_exception_message_is_culture_invariant()
    {
        // Guards the same property CultureInvarianceTests asserts for column
        // mappings, but for the message text: a Turkish locale must not change
        // casing or number formatting in the rendered message. The input is chosen so
        // that it could: tr-TR groups 1234 as "1.234" and lowercases I without a dot (#873).
        var original = CultureInfo.CurrentCulture;

        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("tr-TR");

            var exception = new SqlBulkCopyValidationException
            (
                new InvoiceItem { Id = 1 },
                Enumerable.Repeat(new ValidationResult("The Name field is required."), 1234).ToList()
            );

            return Verifier.Verify(exception.Message);
        }
        finally
        {
            CultureInfo.CurrentCulture = original;
        }
    }
}

// ReSharper restore UnusedAutoPropertyAccessor.Local
// ReSharper restore UnusedMember.Local
