using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations.Schema;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;

/// <summary>Child table of <see cref="OrderRecord"/>; itself the parent of <see cref="OrderLineNoteRecord"/>.</summary>
[Table("OrderLines", Schema = "dbo")]
public sealed record OrderLineRecord
{
    public int OrderId { get; init; }

    public int LineNumber { get; init; }

    public string Sku { get; init; } = string.Empty;

    public OrderLineNoteRecord[] Notes { get; init; } = Array.Empty<OrderLineNoteRecord>();
}
