using System;
using System.Collections.Concurrent;
using System.Linq;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// The map cache holds one entry per mapped type, however many destination names a process
/// loads into (#852).
/// </summary>
public class TypeMapCacheTests
{
    [Fact]
    public void Loading_into_many_tables_caches_one_map_and_shares_its_columns()
    {
        var cache = new ConcurrentDictionary<Type, TypeMap>();
        var cached = TypeMap.Create(typeof(SimpleRecord), null, null, cache);

        var maps = Enumerable
            .Range(1, 50)
            .Select(run => TypeMap.Create(typeof(SimpleRecord), "staging", $"Stage_{run}", cache))
            .ToList();

        Assert.Equal(typeof(SimpleRecord), Assert.Single(cache).Key);
        Assert.Equal("[staging].[Stage_1]", maps[0].QualifiedTableName);
        Assert.Equal("[staging].[Stage_50]", maps[49].QualifiedTableName);
        Assert.All(maps, map => Assert.Same(cached.Columns, map.Columns));
    }



    [Fact]
    public void An_override_leaves_the_cached_map_unchanged()
    {
        var cache = new ConcurrentDictionary<Type, TypeMap>();

        var overridden = TypeMap.Create(typeof(TestRecord), "archive", null, cache);
        var plain = TypeMap.Create(typeof(TestRecord), null, null, cache);

        Assert.Equal("[archive].[TestRecords]", overridden.QualifiedTableName);
        Assert.Equal("[dbo].[TestRecords]", plain.QualifiedTableName);
    }



    [Fact]
    public void A_nested_type_is_cached_once_next_to_its_parent()
    {
        var cache = new ConcurrentDictionary<Type, TypeMap>();

        var map = TypeMap.Create(typeof(ParentRecord), null, "Parents", cache);

        Assert.Equal(2, cache.Count);
        Assert.Same(cache[typeof(ChildRecord)], Assert.Single(map.NestedTables).ChildTypeMap);
    }
}
