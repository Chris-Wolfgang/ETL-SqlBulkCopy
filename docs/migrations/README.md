# Migration Guides

When a release of `Wolfgang.Etl.SqlBulkCopy` contains **breaking changes**,
consumers need a written upgrade path: what changed, why, and the before/after
code to move from the previous version to the new one.

Under [SemVer](https://semver.org/) a breaking change means a `MAJOR` bump once
the package is at 1.0+, but during the pre-1.0 `0.x` line a `0.x → 0.(x+1)` bump
is also permitted to break (see
[ADR-0007](../adr/0007-derive-assemblyversion-from-the-minor.md)).
Either way, a breaking release gets a guide. This folder holds one guide per
breaking transition. The convention is established **proactively** — the
template exists before the first breaking release so a guide is authored
*during* that release's prep, not retrofitted after consumers hit the break.

## Convention

- One file per breaking transition, named `vX-to-vY.md` — e.g. `v0.1-to-v0.2.md`
  for a breaking pre-1.0 bump or `v1-to-v2.md` for a major — created from
  [`TEMPLATE-major-version-migration.md`](TEMPLATE-major-version-migration.md).
- The guide is written as part of the release PR that introduces the breaking
  change — it is reviewed alongside the code, not bolted on later.
- The GitHub Release notes for the breaking release link to its guide.
- Breaking changes and their rationale should already be captured in an
  [ADR](../adr/index.md); the migration guide is the consumer-facing *how to
  upgrade*, the ADR is the *why we changed it*.

## Guides

- [v0.11 → v0.12](v0.11-to-v0.12.md) — a property of an unsupported type throws instead of being skipped; the built-in pre-actions clear nested tables too.
- [v0.7 → v0.8](v0.7-to-v0.8.md) — configure the loader through `SqlBulkCopyLoaderOptions<T>` (ADR-0009); setters deprecated; `ISupportDryRun` dropped.
