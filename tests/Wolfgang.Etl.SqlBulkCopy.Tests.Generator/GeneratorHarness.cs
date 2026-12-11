using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Wolfgang.Etl.SqlBulkCopy.SourceGenerator;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Generator;

/// <summary>
/// Runs <see cref="BulkCopyAccessorGenerator"/> over in-memory source with
/// <see cref="CSharpGeneratorDriver"/> and exposes what it produced, so a test can
/// state an input that once made the generator emit broken code (#734).
/// </summary>
internal static class GeneratorHarness
{
    // NET5_0_OR_GREATER is defined so the generated file's body is compiled, not
    // preprocessed away: the emitted code is only checked when it is compiled.
    private static readonly CSharpParseOptions ParseOptions = new
    (
        LanguageVersion.Latest,
        preprocessorSymbols: new[] { "NET5_0_OR_GREATER" }
    );

    private static readonly Lazy<IReadOnlyList<MetadataReference>> FrameworkReferences = new(LoadFrameworkReferences);



    /// <summary>
    /// Compiles <paramref name="source"/> (plus any <paramref name="additionalReferences"/>)
    /// and runs the generator over it.
    /// </summary>
    public static GeneratorRun Run(string source, params MetadataReference[] additionalReferences)
    {
        var compilation = CreateCompilation("GeneratorProbe", source, additionalReferences);

        var driver = CSharpGeneratorDriver
            .Create
            (
                new[] { new BulkCopyAccessorGenerator().AsSourceGenerator() },
                parseOptions: ParseOptions
            )
            .RunGeneratorsAndUpdateCompilation(compilation, out var output, out var generatorDiagnostics);

        return new GeneratorRun(output, generatorDiagnostics, driver.GetRunResult());
    }



    /// <summary>
    /// Compiles <paramref name="source"/> into an in-memory assembly named
    /// <paramref name="assemblyName"/> and returns a reference to it, for inputs that
    /// need a type from another assembly (no generator runs over it).
    /// </summary>
    public static MetadataReference CompileLibrary(string assemblyName, string source)
    {
        var compilation = CreateCompilation(assemblyName, source, Array.Empty<MetadataReference>());

        using var stream = new MemoryStream();
        var result = compilation.Emit(stream);
        Assert.True(result.Success, string.Join(Environment.NewLine, result.Diagnostics));

        return MetadataReference.CreateFromImage(stream.ToArray());
    }



    private static CSharpCompilation CreateCompilation
    (
        string assemblyName,
        string source,
        IEnumerable<MetadataReference> additionalReferences
    )
    {
        return CSharpCompilation.Create
        (
            assemblyName,
            new[] { CSharpSyntaxTree.ParseText(source, ParseOptions) },
            FrameworkReferences.Value.Concat(additionalReferences),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable)
        );
    }



    private static IReadOnlyList<MetadataReference> LoadFrameworkReferences()
    {
        // The running runtime's assemblies stand in for reference assemblies; add the
        // library that defines [BulkCopyable] and the registries the generated code calls.
        var trusted = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries);

        return trusted
            .Append(typeof(BulkCopyableAttribute).Assembly.Location)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .Select(static path => (MetadataReference)MetadataReference.CreateFromFile(path))
            .ToList();
    }
}



/// <summary>The result of one <see cref="GeneratorHarness.Run"/>.</summary>
internal sealed class GeneratorRun
{
    private readonly GeneratorDriverRunResult _runResult;



    public GeneratorRun
    (
        Compilation output,
        ImmutableArray<Diagnostic> generatorDiagnostics,
        GeneratorDriverRunResult runResult
    )
    {
        Output = output;
        GeneratorDiagnostics = generatorDiagnostics;
        _runResult = runResult;
    }



    /// <summary>The input compilation plus every generated file.</summary>
    public Compilation Output { get; }



    /// <summary>Diagnostics the driver reported, such as CS8785 when the generator throws.</summary>
    public ImmutableArray<Diagnostic> GeneratorDiagnostics { get; }



    /// <summary>The generated files.</summary>
    public IReadOnlyList<SyntaxTree> GeneratedTrees => _runResult.GeneratedTrees;



    /// <summary>
    /// Asserts the generator did not fail and the whole output compilation, generated
    /// code included, has no errors and emits.
    /// </summary>
    public void AssertCompilesCleanly()
    {
        Assert.Empty(GeneratorDiagnostics);
        Assert.Null(_runResult.Results.Single().Exception);

        var errors = Output
            .GetDiagnostics()
            .Where(static d => d.Severity == DiagnosticSeverity.Error)
            .ToList();
        Assert.Empty(errors);

        using var stream = new MemoryStream();
        var emit = Output.Emit(stream);
        Assert.True(emit.Success, string.Join(Environment.NewLine, emit.Diagnostics));
    }



    /// <summary>
    /// Returns the generated file for <paramref name="fullyQualifiedTypeName"/>
    /// (e.g. <c>global::Probe.Widget</c>), or <c>null</c> when none was generated.
    /// </summary>
    public GeneratedType? For(string fullyQualifiedTypeName)
    {
        var tree = GeneratedTrees.SingleOrDefault
        (
            t => t
                .GetRoot()
                .DescendantNodes()
                .OfType<InvocationExpressionSyntax>()
                .Any(i => IsRegisterCallFor(i, fullyQualifiedTypeName))
        );

        return tree is null
            ? null
            : new GeneratedType(Output.GetSemanticModel(tree), tree.GetRoot());
    }



    private static bool IsRegisterCallFor(InvocationExpressionSyntax invocation, string fullyQualifiedTypeName)
    {
        return string.Equals(invocation.Expression.ToString(), "global::Wolfgang.Etl.SqlBulkCopy.GeneratedAccessorRegistry.Register", StringComparison.Ordinal)
            && invocation.ArgumentList.Arguments[0].Expression is TypeOfExpressionSyntax typeOf
            && string.Equals(typeOf.Type.ToString(), fullyQualifiedTypeName, StringComparison.Ordinal);
    }
}



/// <summary>What the generator emitted for one <c>[BulkCopyable]</c> type.</summary>
internal sealed class GeneratedType
{
    private readonly SemanticModel _model;
    private readonly SyntaxNode _root;



    public GeneratedType(SemanticModel model, SyntaxNode root)
    {
        _model = model;
        _root = root;
    }



    /// <summary>The property names a getter is registered for, in emission order.</summary>
    public IReadOnlyList<string> RegisteredGetters => RegistrationArguments("GeneratedAccessorRegistry.Register", 1);



    /// <summary>The enum types an enum converter is registered for, fully qualified.</summary>
    public IReadOnlyList<string> RegisteredEnumConverters => Invocations("GeneratedAccessorRegistry.RegisterEnumConverter")
        .Select(i => ((TypeOfExpressionSyntax)i.ArgumentList.Arguments[0].Expression).Type.ToString())
        .ToList();



    /// <summary>Whether a full type descriptor is registered (as opposed to reflection fallback).</summary>
    public bool HasDescriptor => Invocations("GeneratedTypeMapRegistry.Register").Any();



    /// <summary>The descriptor's (property, column) pairs, with column names as the compiler sees them.</summary>
    public IReadOnlyList<(string Property, string Column)> DescriptorColumns => Creations("GeneratedColumnDescriptor")
        .Select(c => (Constant(c.ArgumentList!.Arguments[0]), Constant(c.ArgumentList.Arguments[1])))
        .ToList();



    /// <summary>The descriptor's nested-table property names.</summary>
    public IReadOnlyList<string> DescriptorNestedTables => Creations("GeneratedNestedTableDescriptor")
        .Select(c => Constant(c.ArgumentList!.Arguments[0]))
        .ToList();



    /// <summary>The descriptor's skipped (unsupported-type) property names.</summary>
    public IReadOnlyList<string> DescriptorSkippedProperties => _root
        .DescendantNodes()
        .OfType<ArrayCreationExpressionSyntax>()
        .Where(static a => string.Equals(a.Type.ElementType.ToString(), "string", StringComparison.Ordinal))
        .SelectMany(static a => a.Initializer!.Expressions)
        .Select(e => (string)_model.GetConstantValue(e).Value!)
        .ToList();



    private IReadOnlyList<string> RegistrationArguments(string method, int argumentIndex) => Invocations(method)
        .Select(i => Constant(i.ArgumentList.Arguments[argumentIndex]))
        .ToList();



    private IEnumerable<InvocationExpressionSyntax> Invocations(string method) => _root
        .DescendantNodes()
        .OfType<InvocationExpressionSyntax>()
        .Where(i => i.Expression.ToString().EndsWith("." + method, StringComparison.Ordinal));



    private IEnumerable<ObjectCreationExpressionSyntax> Creations(string typeName) => _root
        .DescendantNodes()
        .OfType<ObjectCreationExpressionSyntax>()
        .Where(c => c.Type.ToString().EndsWith("." + typeName, StringComparison.Ordinal));



    private string Constant(ArgumentSyntax argument) => (string)_model.GetConstantValue(argument.Expression).Value!;
}
