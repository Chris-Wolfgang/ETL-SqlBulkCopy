using System.ComponentModel.DataAnnotations.Schema;

namespace GcProfileWorkload;

/// <summary>The record shape loaded by the GC-profile workload.</summary>
/// <remarks>
/// A positional record: the loader reads the properties through reflection only, so plain
/// auto-properties leave their getters with no compile-time caller, which InspectCode reports
/// as UnusedAutoPropertyAccessor.Global. The record's own members read them.
/// </remarks>
/// <param name="Id">The row's identifier.</param>
/// <param name="WidgetName">The widget's name.</param>
/// <param name="Price">The widget's price.</param>
[Table("Widgets", Schema = "dbo")]
public sealed record Widget
(
    int Id,
    [property: Column("WidgetName")] string WidgetName,
    decimal Price
);
