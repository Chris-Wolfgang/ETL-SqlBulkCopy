using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// Mutation-hardening tests for <see cref="TypeMap"/> element-type detection and
/// override normalization (#163).
/// </summary>
public class TypeMapMutationHardeningTests
{
    [Fact]
    public void Create_when_schema_and_table_overrides_are_whitespace_shares_cache_instance_with_null()
    {
        // Whitespace/empty overrides are normalized to null so ("   "), ("") and
        // (null) all return the cached map itself. A mutant that skips the
        // normalization treats the whitespace as a real name and returns a copy.
        var whitespace = TypeMap.Create(typeof(SimpleRecord), "   ", "   ");
        var none = TypeMap.Create(typeof(SimpleRecord));

        Assert.Same(none, whitespace);
    }
}
