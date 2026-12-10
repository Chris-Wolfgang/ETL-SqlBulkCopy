using System.ComponentModel.DataAnnotations.Schema;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;

/// <summary>Grandchild table of <see cref="OrderRecord"/>, reached through <see cref="OrderLineRecord.Notes"/>.</summary>
[Table("OrderLineNotes", Schema = "dbo")]
public sealed record OrderLineNoteRecord
{
    public int OrderId { get; init; }

    public int LineNumber { get; init; }

    public string Text { get; init; } = string.Empty;
}
