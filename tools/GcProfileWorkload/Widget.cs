using System.ComponentModel.DataAnnotations.Schema;
using JetBrains.Annotations;

namespace GcProfileWorkload;

/// <summary>The record shape loaded by the GC-profile workload.</summary>
/// <remarks>
/// The loader reads the properties through reflection only, so nothing reads them at compile
/// time: as plain auto-properties InspectCode reported UnusedAutoPropertyAccessor.Global, and as
/// positional parameters it reports NotAccessedPositionalProperty.Global. UsedImplicitly with
/// WithMembers tells it the members are used by reflection, for this type alone.
/// </remarks>
/// <param name="Id">The row's identifier.</param>
/// <param name="WidgetName">The widget's name.</param>
/// <param name="Price">The widget's price.</param>
[Table("Widgets", Schema = "dbo")]
[UsedImplicitly(ImplicitUseTargetFlags.WithMembers)]
public sealed record Widget
(
    int Id,
    [property: Column("WidgetName")] string WidgetName,
    decimal Price
);
