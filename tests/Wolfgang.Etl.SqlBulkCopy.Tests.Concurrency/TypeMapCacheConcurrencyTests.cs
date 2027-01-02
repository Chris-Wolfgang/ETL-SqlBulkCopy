#pragma warning disable S125 // narrative header describes concurrency invariant, not commented-out code
// Coyote concurrency driver for TypeMap's cache.
//
// TypeMap.Cache is a ConcurrentDictionary keyed by (type, schema, table);
// TypeMap.Create builds a map and publishes it via GetOrAdd. Concurrent
// first-time callers for the same key race on that GetOrAdd — the invariant
// is that every caller ends up with the SAME TypeMap instance (reference-equal
// via the cache), never a duplicate or partially-built one.
//
// What a run proves depends on whether the assemblies were rewritten (#871):
//   - Plain `dotnet test` (PR CI, build-pr.ps1): Coyote controls nothing, because
//     Task.Run, Task.WaitAll and ConcurrentDictionary are its scheduling points only
//     after `coyote rewrite`. Each iteration is one ordinary thread-pool run, so this
//     is a repeated stress test, not an exploration of schedules.
//   - After `coyote rewrite` of this assembly and Wolfgang.Etl.SqlBulkCopy.dll: the
//     engine takes control of the scheduler and explores interleavings a stress loop
//     would rarely reproduce. Set COYOTE_REWRITTEN=true for such a run; the test then
//     fails if the engine took no scheduling step, so a skipped rewrite is not silent.
// Iterations come from COYOTE_ITERATIONS. Each run prints Coyote's own report.
//
// Refs #89.
#pragma warning restore S125

using System.ComponentModel.DataAnnotations.Schema;
using JetBrains.Annotations;
using Microsoft.Coyote;
using Microsoft.Coyote.SystematicTesting;
using Xunit;
using Xunit.Abstractions;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Concurrency;

[UsedImplicitly(ImplicitUseKindFlags.Default, ImplicitUseTargetFlags.WithMembers)]
[Table("concurrent_probe")]
internal sealed class ConcurrentProbe
{
    public int Id { get; set; }

    public string Value { get; set; } = string.Empty;
}



public class TypeMapCacheConcurrencyTests
{
    private readonly ITestOutputHelper _output;



    public TypeMapCacheConcurrencyTests(ITestOutputHelper output)
    {
        _output = output;
    }



    // Gives every Coyote iteration its own cache key (#730). TypeMap.Cache is process-wide,
    // so with one fixed key only the first iteration found a cold cache; every later one took
    // the TryGetValue hit path and never raced on GetOrAdd.
    private static int _iterationKey;



    private static int Iterations =>
        int.TryParse(Environment.GetEnvironmentVariable("COYOTE_ITERATIONS"), out var n) && n > 0
            ? n
            : 100;



    private static bool IsRewrittenRun => string.Equals
    (
        Environment.GetEnvironmentVariable("COYOTE_REWRITTEN"),
        "true",
        StringComparison.OrdinalIgnoreCase
    );



    /// <summary>
    /// Under any interleaving of N concurrent <c>TypeMap.Create</c> callers for
    /// the same type, every caller must observe the SAME cached instance. A
    /// racy GetOrAdd would surface as two callers holding different maps.
    /// </summary>
    [Fact]
    [Trait("Category", "Concurrency")]
    public void TypeMap_Create_is_race_free_under_concurrent_access()
    {
        RunUnderCoyote(() =>
        {
            const int workers = 4;
            var results = new TypeMap[workers];
            var tasks = new Task[workers];
            var tableName = $"concurrent_probe_{Interlocked.Increment(ref _iterationKey)}";

            for (var i = 0; i < workers; i++)
            {
                var idx = i;
                tasks[i] = Task.Run(() =>
                {
                    results[idx] = TypeMap.Create(typeof(ConcurrentProbe), tableName: tableName);
                });
            }

#pragma warning disable VSTHRD002 // Coyote schedules cooperatively; sync-wait IS the test
            Task.WaitAll(tasks);
#pragma warning restore VSTHRD002

            var first = results[0];
            Microsoft.Coyote.Specifications.Specification.Assert(
                string.Equals(first.TableName, tableName, StringComparison.Ordinal),
                "Worker 0 received a map for table '{0}', not this iteration's '{1}'.",
                first.TableName,
                tableName);
            for (var i = 1; i < workers; i++)
            {
                Microsoft.Coyote.Specifications.Specification.Assert(
                    ReferenceEquals(results[i], first),
                    "Worker {0} received a different TypeMap instance than worker 0 — the cache GetOrAdd raced.",
                    i);
            }
        });
    }



    /// <summary>
    /// The map the workers above race to publish must also be a working map for
    /// the probe: each column reads the matching property value. Without this a
    /// cache that published an empty or mis-wired map would still satisfy the
    /// reference-equality invariant.
    /// </summary>
    [Fact]
    [Trait("Category", "Concurrency")]
    public void TypeMap_Create_for_the_probe_reads_its_property_values()
    {
        var probe = new ConcurrentProbe { Id = 7, Value = "seven" };

        var values = TypeMap
            .Create(typeof(ConcurrentProbe))
            .Columns
            .Select(column => column.GetValue(probe))
            .ToArray();

        Assert.Equal
        (
            new object?[] { 7, "seven" },
            values
        );
    }



    private void RunUnderCoyote(Action body)
    {
        var config = Configuration.Create()
            .WithTestingIterations((uint)Iterations)
            .WithMaxSchedulingSteps(500)
            .WithVerbosityEnabled();

        using var engine = TestingEngine.Create(config, body);
        engine.Run();

        var report = engine.TestReport;
        _output.WriteLine(report.GetText(config));
        Assert.True
        (
            !IsRewrittenRun || report.TotalExploredFairSteps + report.TotalExploredUnfairSteps > 0,
            "COYOTE_REWRITTEN is set but Coyote took no scheduling step, so nothing was explored. " +
            "Run `coyote rewrite` on the test and library assemblies first."
        );
        Assert.True(
            report.NumOfFoundBugs == 0,
            $"Coyote found {report.NumOfFoundBugs} bug(s). " +
            $"First: {(report.BugReports.Count > 0 ? report.BugReports.First() : "(no repro)")}");
    }
}
