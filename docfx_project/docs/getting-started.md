# Getting Started

This guide will help you quickly get up and running with Wolfgang.Etl.SqlBulkCopy.

## Prerequisites

- **.NET** — the package targets `net462`, `net481`, `netstandard2.0`, `net5.0`,
  `net6.0`, `net7.0`, `net8.0`, `net10.0` and `net11.0`. The `netstandard2.0` build covers the
  runtimes without a direct target (.NET Core 2.0–3.1), so .NET Framework 4.6.2+ and
  any modern .NET can consume it.
- **A reachable Microsoft SQL Server** and a destination table whose columns match
  the record type you intend to load.

## Installation

### Via NuGet Package Manager

```bash
dotnet add package Wolfgang.Etl.SqlBulkCopy
```

### Via Package Manager Console

```powershell
Install-Package Wolfgang.Etl.SqlBulkCopy
```

## Quick Start

Describe the destination with attributes, then hand the loader an
`IAsyncEnumerable<TRecord>`:

```csharp
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations.Schema;
using System.Threading;
using Microsoft.Data.SqlClient;
using Wolfgang.Etl.SqlBulkCopy;

[Table("Customers", Schema = "dbo")]
public sealed record Customer
{
    public int Id { get; init; }

    public string Name { get; init; } = string.Empty;

    public decimal Balance { get; init; }
}

async IAsyncEnumerable<Customer> ReadSourceAsync()
{
    // your source: file, API, another database, etc.
    yield return new Customer { Id = 1, Name = "Acme", Balance = 100m };
    yield return new Customer { Id = 2, Name = "Contoso", Balance = 250m };
}

using var connection = new SqlConnection("Server=.;Database=Sandbox;Integrated Security=True;Encrypt=True;");
await connection.OpenAsync();

var loader = new SqlBulkCopyLoader<Customer>
(
    connection,
    new SqlBulkCopyLoaderOptions<Customer>
    {
        BatchSize = 10_000,
        PreAction = PreAction.TruncateTable
    }
);

await loader.LoadAsync(ReadSourceAsync(), CancellationToken.None);
```

## Common Tasks

### Report progress

```csharp
var progress = new Progress<SqlBulkCopyReport>(r =>
    Console.WriteLine($"{r.CurrentItemCount} rows in {r.BatchCount} batch(es), {r.CurrentSkippedItemCount} skipped"));

await loader.LoadAsync(ReadSourceAsync(), progress, CancellationToken.None);
```

### Validate rows before loading

```csharp
var loader = new SqlBulkCopyLoader<Customer>
(
    connection,
    new SqlBulkCopyLoaderOptions<Customer>
    {
        EnableDataValidation = true,
        ValidationFailureBehavior = ValidationFailureBehavior.Skip,
        OnValidationFailed = (item, errors) => Console.WriteLine($"skipped: {errors.Count} error(s)")
    }
);
```

### Rehearse without writing

```csharp
var loader = new SqlBulkCopyLoader<Customer>
(
    connection,
    new SqlBulkCopyLoaderOptions<Customer>
    {
        IsDryRun = true
    }
);

// Enumerates, maps, validates, counts and logs — but issues no SQL.
await loader.LoadAsync(ReadSourceAsync(), CancellationToken.None);
```

## Next Steps

- Explore the [API Reference](../api/index.md) for detailed documentation
- Read the [Introduction](introduction.md) to learn more about Wolfgang.Etl.SqlBulkCopy
- Check out example projects in the [GitHub repository](https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy)

## Common Issues

- **`InvalidOperationException` about a missing connection** — `PreAction` /
  `PostAction` values that issue SQL need a loader constructed with a
  `SqlConnection`.
- **Column not loaded** — check the property has a public getter, is not marked
  `[NotMapped]`, and has a [supported type](#supported-property-types); the column
  name comes from `[Column]` when present, otherwise the property name. A public
  property of any other type is skipped: the load succeeds without that column's
  data, and the loader logs one warning (event id 107) per record type naming the
  skipped properties.
- **A container type is copied as an empty table** — a type with only nested
  collection properties and no columns must be marked `[NotMapped]`; otherwise it
  maps to a table of its own, and the loader logs a warning (event id 108) per
  such type. A later breaking release will reject it when the map is built.
- **Native AOT falls back to reflection** — mark the record `[BulkCopyable]` so
  the bundled source generator emits accessors at compile time.

## Supported property types

A public, readable, non-`[NotMapped]` property becomes a column when its type is one of:

`bool`, `byte`, `char`, `short`, `int`, `long`, `float`, `double`, `decimal`, `string`,
`byte[]`, `Guid`, `DateTime`, `DateTimeOffset`, `TimeSpan`, `DateOnly` and `TimeOnly`
(the last two on .NET 6 and later), their `Nullable<T>` forms, and an enum whose
underlying type is one of the integral types above (`byte`, `short`, `int`, `long`).

A property that is an `IEnumerable` of a class (other than `string` / `byte[]`) becomes a
nested child table. Everything else is skipped without an error, including `sbyte`,
`ushort`, `uint`, `ulong`, enums backed by those, `char[]`, a single complex-object
property, and collections whose element type is a struct or an interface. Each load
logs one warning (event id 107) per record type that has such properties, naming them,
on both the reflection and the `[BulkCopyable]` paths. Mark such a property
`[NotMapped]` to make the omission explicit and silence the warning. A later breaking
release will reject these properties when the map is built.

## Additional Resources

- [GitHub Repository](https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy)
- [Contributing Guidelines](https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/blob/main/CONTRIBUTING.md)
- [Report an Issue](https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/issues)
