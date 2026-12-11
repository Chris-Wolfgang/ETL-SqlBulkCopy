type: internal

Removed a `using System.Linq;` from `SqlBulkCopyLoader.cs` that became unused when value-type batches stopped going through `Cast<object>()`.
