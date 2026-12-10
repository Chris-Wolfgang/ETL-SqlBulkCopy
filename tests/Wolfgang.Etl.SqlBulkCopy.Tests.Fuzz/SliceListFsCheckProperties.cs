// FsCheck properties over the loader's batch slicing.
//
// They are real properties (SliceList is not covered by MappingFuzz), but the
// reason this project uses FsCheck as well as CsCheck is OpenSSF Scorecard: its
// Fuzzing check detects FsCheck in C# files and not CsCheck. Upstream fix:
// https://github.com/ossf/scorecard/pull/5552. When a Scorecard release that
// detects CsCheck reaches scorecard-action, port these properties to CsCheck and
// drop the FsCheck reference (tracking issue: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/issues/805).
//
// Case count follows the suite's CsCheck_Iter (set by fuzz.yaml for the scheduled
// run), so both libraries run the same number of cases; 100 when it is unset.

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using FsCheck;
using FsCheck.Fluent;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Fuzz;

public class SliceListFsCheckProperties
{
    private static readonly Config FuzzConfig = Config.QuickThrowOnFailure.WithMaxTest
    (
        int.TryParse
        (
            Environment.GetEnvironmentVariable("CsCheck_Iter"),
            NumberStyles.Integer,
            CultureInfo.InvariantCulture,
            out var iterations
        ) && iterations > 0 ? iterations : 100
    );



    /// <summary>
    /// For any list and any in-range window, <c>SliceList</c> returns exactly the
    /// elements <c>source[offset .. offset + count)</c>, in order.
    /// </summary>
    [Fact]
    [Trait("Category", "Fuzz")]
    public void SliceList_returns_exactly_the_requested_window()
    {
        Prop
            .ForAll<int[], NonNegativeInt, NonNegativeInt>
            (
                (values, offsetSeed, countSeed) =>
                {
                    var source = values.Cast<object>().ToArray();
                    var offset = offsetSeed.Get % (source.Length + 1);
                    var count = countSeed.Get % (source.Length - offset + 1);

                    return SqlBulkCopyLoader<FuzzRecord>
                        .SliceList(source, offset, count)
                        .SequenceEqual(source.Skip(offset).Take(count));
                }
            )
            .Check(FuzzConfig);
    }



    /// <summary>
    /// For any list, a window that spans the whole list returns the source itself
    /// rather than a copy (the no-allocation path the batch writer relies on).
    /// </summary>
    [Fact]
    [Trait("Category", "Fuzz")]
    public void SliceList_full_span_returns_the_source_instance()
    {
        Prop
            .ForAll<int[]>
            (
                values =>
                {
                    IReadOnlyList<object> source = values.Cast<object>().ToArray();

                    return ReferenceEquals
                    (
                        source,
                        SqlBulkCopyLoader<FuzzRecord>.SliceList(source, 0, source.Count)
                    );
                }
            )
            .Check(FuzzConfig);
    }
}
