// GC.GetAllocatedBytesForCurrentThread() does not exist on the older .NET
// Framework reference assemblies (net462/net47/net471 — CS0117), so this whole
// file compiles only on .NET Core / .NET 5+ targets, where the API is
// guaranteed. The allocation behavior it guards is runtime-independent, so
// running it on the modern TFMs (netcoreapp3.1 + net5.0–net10.0) is sufficient.
// The entire file — usings included — is inside the guard so excluded TFMs
// don't trip the unused-using analyzer under warnings-as-errors.
#if NETCOREAPP
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// Guards that hot-path methods which have deliberately chosen a zero-allocation
/// shape keep it. A method that "looks identical but allocates" silently
/// regresses perf-critical consumers, and neither the compiler nor the normal
/// test suite would catch it.
/// </summary>
public class AllocationTests
{
    // Consume the result through a non-inlinable sink so the JIT cannot elide
    // the call (and thus the measurement) as dead code.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void Consume(object value)
    {
        _ = value;
    }



    // How many times the measured loop is run before the test gives up. The runtime's tiered
    // compilation can promote a method (or replace a running loop on the stack, OSR) while the
    // loop is being measured, and that one-time codegen work is charged to this thread: CI has
    // seen exactly 32,664 bytes on macOS and Windows ARM64 runners for a method that allocates
    // nothing. Once tiering has settled a pass measures 0. A real regression allocates on every
    // call, so it never measures 0 and still fails, whatever the number of attempts.
    private const int MaxAttempts = 5;



    [Fact]
    public void SliceList_full_span_fast_path_allocates_nothing()
    {
        // The full-span case (offset == 0 && count == source.Count) returns the
        // source reference unchanged — the batching loop hits it on every batch
        // that isn't the final short one, so it must not allocate.
        IReadOnlyList<object> source = new object[] { 1, 2, 3, 4, 5 };

        // Warm up: force JIT compilation of SliceList and Consume before we
        // start counting, so first-call codegen allocations aren't measured.
        for (var i = 0; i < 200; i++)
        {
            Consume(SqlBulkCopyLoader<TestRecord>.SliceList(source, 0, source.Count));
        }

        var allocated = long.MaxValue;
        for (var attempt = 0; attempt < MaxAttempts && allocated != 0; attempt++)
        {
            allocated = MeasureFullSpanSlices(source);
        }

        Assert.Equal(0, allocated);
    }



    // The measured loop lives in its own method so each attempt calls code the runtime may
    // already have promoted, instead of one long-running loop in the test method itself.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static long MeasureFullSpanSlices(IReadOnlyList<object> source)
    {
        var before = System.GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 10_000; i++)
        {
            Consume(SqlBulkCopyLoader<TestRecord>.SliceList(source, 0, source.Count));
        }

        return System.GC.GetAllocatedBytesForCurrentThread() - before;
    }
}
#endif
