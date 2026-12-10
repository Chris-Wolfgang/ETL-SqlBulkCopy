using System.ComponentModel.DataAnnotations.Schema;
using System.Diagnostics.CodeAnalysis;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;

/// <summary>
/// #732: two column names that are equal under an ordinal case-insensitive compare but
/// differ under tr-TR's culture compare (upper-casing "title" there gives "TİTLE").
/// </summary>
[Table("TurkishIColumnRecords")]
[ExcludeFromCodeCoverage]
public sealed class TurkishIColumnRecord
{
    [Column("TITLE")]
    public string Upper { get; set; } = string.Empty;

    [Column("title")]
    public string Lower { get; set; } = string.Empty;
}
