using System.ComponentModel.DataAnnotations.Schema;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;

/// <summary>Enum properties of several underlying types, for the enum conversion tests (#734).</summary>
[Table("EnumRows", Schema = "dbo")]
public sealed record EnumRecord
{
    public int Id { get; init; }

    public OrderStatus Status { get; init; }

    public Priority Priority { get; init; }

    public LongBackedValue Flags { get; init; }
}
