using System.Collections.Generic;
using System.ComponentModel.DataAnnotations.Schema;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;

/// <summary>
/// Parent of a parent/child pair whose child table has a foreign key to this table (#606).
/// </summary>
[Table("FkParents", Schema = "dbo")]
public record FkParentRecord
{
    public int Id { get; init; }

    public IList<FkChildRecord> Children { get; init; } = new List<FkChildRecord>();
}
