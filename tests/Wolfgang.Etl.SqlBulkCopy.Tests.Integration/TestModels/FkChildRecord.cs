using System.ComponentModel.DataAnnotations.Schema;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;

/// <summary>
/// Child row of <see cref="FkParentRecord"/>; <see cref="ParentId"/> carries the foreign key.
/// </summary>
[Table("FkChildren", Schema = "dbo")]
public record FkChildRecord
{
    public int Id { get; init; }

    public int ParentId { get; init; }
}
