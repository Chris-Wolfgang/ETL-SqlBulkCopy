using System.Collections.Generic;
using System.ComponentModel.DataAnnotations.Schema;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;

/// <summary>Parent of a two-level nested table hierarchy (#734).</summary>
[Table("Orders", Schema = "dbo")]
public sealed record OrderRecord
{
    public int OrderId { get; init; }

    public string Customer { get; init; } = string.Empty;

    public IList<OrderLineRecord> Lines { get; init; } = new List<OrderLineRecord>();
}
