# BulkLoadQuickstart

A minimal, runnable consumer of `SqlBulkCopyLoader<T>`: it streams a
variable-size workload into SQL Server with batching, a truncate-before-load
pre-action, and live per-batch progress reporting.

It exercises the loader's core public surface — attribute-driven column
mapping (`[Table]` / `[Column]` / `[NotMapped]`), `BatchSize`,
`BulkCopyTimeout`, `PreAction`, and `LoadAsync(source, progress)` — in one
realistic flow. (The shadow-workload latency harness is a separate project,
`samples/Wolfgang.Etl.SqlBulkCopy.ShadowWorkloads/`.)

## Prerequisites

- .NET 11 SDK to build this repository (`global.json` pins 11.0.100 with
  `latestFeature` roll-forward). That is a build-tool requirement only: this
  example targets `net10.0`, and your own project can target any framework the
  package ships for (.NET Framework 4.6.2+, `netstandard2.0`, or .NET 5 through 11).
- A reachable SQL Server (LocalDB, a container, or a real instance) containing:

  ```sql
  CREATE TABLE dbo.Customers
  (
      Id       INT            NOT NULL,
      FullName NVARCHAR(200)  NOT NULL,
      Balance  DECIMAL(18, 2) NOT NULL
  );
  ```

## Run

```bash
# The connection string is read from the environment — no secrets in source.
export SQLBULKCOPY_SAMPLE_CONNECTION="Server=.;Database=Sandbox;Integrated Security=True;Encrypt=True;TrustServerCertificate=True;"

dotnet run -c Release --project examples/BulkLoadQuickstart
```

Expected output (progress lines are timer-driven, so their number and counts vary per run, and a fast load may print none):

```
Loading customers...
  batch 1: 10000 items written
  batch 2: 20000 items written
  ...
Done.
```

If `SQLBULKCOPY_SAMPLE_CONNECTION` is unset the sample prints setup instructions
and exits without touching a database.
