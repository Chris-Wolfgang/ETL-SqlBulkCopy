using System.Collections.Generic;
using System.ComponentModel.DataAnnotations.Schema;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit.TestModels;

/// <summary>
/// Two collections of the same child type, so the child table is reached twice (#606).
/// </summary>
[Table("TwinParents")]
public record TwinChildCollectionsRecord
{
    public int TwinParentId { get; init; }

    public IList<ChildRecord> Current { get; init; } = new List<ChildRecord>();

    public IList<ChildRecord> Archived { get; init; } = new List<ChildRecord>();
}
