using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;
using Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;
using Wolfgang.Etl.TestKit.Xunit;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// The loader resolves column names case-insensitively
/// (<see cref="StringComparer.OrdinalIgnoreCase"/> in <c>TypeMap</c> and
/// <c>TypeMapReader</c>). "Case-insensitive" is culture-dependent unless it is
/// explicitly ordinal: under <c>tr-TR</c> the dotted/dotless-I fold changes
/// which strings compare equal, so a future switch to a culture-sensitive
/// comparer (e.g. <c>CurrentCultureIgnoreCase</c>) would silently change column
/// matching for any name containing <c>I</c>/<c>i</c> — but only when the host
/// runs under Turkish. These tests run the mapping path under hostile cultures
/// and assert the observable output is identical to the invariant run, locking
/// in the ordinal choice.
/// </summary>
[Collection(TestCollections.AmbientCulture)]
public class CultureInvarianceTests
{
    // The full hostile-culture matrix required by issue #97, each chosen for a
    // distinct string-handling trap:
    //   tr-TR — dotted/dotless-I case folding (the important one here)
    //   de-DE — decimal comma / grouping
    //   zh-CN — collation + simplified-Chinese formatting
    //   ar-SA — RTL + Hindi-Arabic digit shapes
    //   ja-JP — full-width digits / non-Latin script
    // en-US is the CI default and the invariance baseline.
    public static IEnumerable<object[]> HostileCultures()
    {
        yield return new object[] { "tr-TR" };
        yield return new object[] { "de-DE" };
        yield return new object[] { "zh-CN" };
        yield return new object[] { "ar-SA" };
        yield return new object[] { "ja-JP" };
        yield return new object[] { "en-US" };
    }



    [Theory]
    [MemberData(nameof(HostileCultures))]
    public async Task LoadAsync_resolves_column_mappings_identically_under_any_culture(string cultureName)
    {
        var mappingsUnderCulture = await RunLoadAndCaptureMappingsAsync(cultureName);

        // The mapping set must be exactly the invariant-culture result — the
        // property names Id / FullName / Amount all round-trip regardless of
        // the ambient culture's case-folding rules.
        Assert.Equal
        (
            new[] { ("Amount", "Amount"), ("FullName", "FullName"), ("Id", "Id") },
            mappingsUnderCulture
        );
    }



    [Fact]
    public async Task LoadAsync_column_mappings_are_stable_across_tr_TR_and_invariant()
    {
        var underTurkish = await RunLoadAndCaptureMappingsAsync("tr-TR");
        var underInvariant = await RunLoadAndCaptureMappingsAsync(CultureInfo.InvariantCulture.Name);

        Assert.Equal(underInvariant, underTurkish);
    }



    // The two tests below are the ones that actually bite on the comparer choice (#732): the
    // mapping tests above use names that never collide under any comparer, and the fake wrapper
    // never calls GetOrdinal, so switching both comparers to CurrentCultureIgnoreCase left them
    // green. Under tr-TR, "TITLE" / "title" and "id" / "Id" are equal only when compared ordinally.

    [Fact]
    public void TypeMap_Create_under_tr_TR_rejects_column_names_that_differ_only_by_case()
    {
        var ex = RunUnderCulture
        (
            "tr-TR",
            () => Record.Exception(() => TypeMap.Create(typeof(TurkishIColumnRecord)))
        );

        Assert.IsType<InvalidOperationException>(ex);
    }



    [Fact]
    public void TypeMapReader_GetOrdinal_under_tr_TR_finds_column_Id_by_the_name_id()
    {
        var ordinal = RunUnderCulture
        (
            "tr-TR",
            () =>
            {
                var map = TypeMap.Create(typeof(TestRecord));
                using var reader = new TypeMapReader(new object[] { new TestRecord { Id = 1 } }, map);
                return reader.GetOrdinal("id");
            }
        );

        Assert.Equal(0, ordinal);
    }



    private static T RunUnderCulture<T>(string cultureName, Func<T> action)
    {
        var originalCulture = CultureInfo.CurrentCulture;
        var originalUiCulture = CultureInfo.CurrentUICulture;
        try
        {
            var culture = CultureInfo.GetCultureInfo(cultureName);
            CultureInfo.CurrentCulture = culture;
            CultureInfo.CurrentUICulture = culture;
            return action();
        }
        finally
        {
            CultureInfo.CurrentCulture = originalCulture;
            CultureInfo.CurrentUICulture = originalUiCulture;
        }
    }



    private static async Task<IReadOnlyList<(string Source, string Destination)>> RunLoadAndCaptureMappingsAsync(string cultureName)
    {
        var originalCulture = CultureInfo.CurrentCulture;
        var originalUiCulture = CultureInfo.CurrentUICulture;

        try
        {
            var culture = CultureInfo.GetCultureInfo(cultureName);
            CultureInfo.CurrentCulture = culture;
            CultureInfo.CurrentUICulture = culture;

            var factory = new FakeSqlBulkCopyWrapperFactory();
            var timer = new ManualProgressTimer();
            var sut = new SqlBulkCopyLoader<TestRecord>(factory, timer, logger: null);

            await sut.LoadAsync(ToAsyncEnumerableAsync(CreateTestItems(1)));

            // Guard the index so a future refactor that stops creating wrappers
            // reports the real cause instead of an opaque IndexOutOfRange.
            Assert.NotEmpty(factory.CreatedWrappers);

            return factory.CreatedWrappers[0].ColumnMappings
                .OrderBy(m => m.Source, StringComparer.Ordinal)
                .ToList();
        }
        finally
        {
            CultureInfo.CurrentCulture = originalCulture;
            CultureInfo.CurrentUICulture = originalUiCulture;
        }
    }



    private static IReadOnlyList<TestRecord> CreateTestItems(int count)
    {
        return Enumerable.Range(1, count)
            .Select(i => new TestRecord { Id = i, Name = $"Item{i}", Amount = i * 10m })
            .ToList();
    }



    private static async IAsyncEnumerable<T> ToAsyncEnumerableAsync<T>(IEnumerable<T> items)
    {
        foreach (var item in items)
        {
            yield return item;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }
}
