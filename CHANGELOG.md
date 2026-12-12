# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

A release date is the local date the release PR assembled its section (`scripts/changelog.ps1 assemble`),
so it can be one day earlier than the GitHub release, which is timestamped in UTC.

## [Unreleased]

### Added

### Changed

### Deprecated

### Removed

### Fixed

### Security


## [0.12.0] - 2026-12-12

### Breaking changes

- `PreAction.DeleteAllRecords` and `PreAction.TruncateTable` now clear every table the load writes, the destination table and each nested-collection table (children before parents), instead of the destination table only; they also work on a `[NotMapped]` record type that only carries nested collections. (#606)
- A public, readable property that is not `[NotMapped]` and whose type is not a supported column type (for example `uint`, `ulong`, a `uint`-backed enum, `Uri`, `char[]`, a single complex object, or a collection of a struct, interface, `string` or `[NotMapped]` class) now makes building the column map throw `InvalidOperationException` naming the type and the properties, on both the reflection and the `[BulkCopyable]` paths. Until now such properties were skipped and logged as warning event 107, which is removed. To migrate, mark each named property `[NotMapped]` or change it to a supported type. (#658)

### Fixed

- The `[BulkCopyable]` source generator no longer emits code that fails to compile for a type that inherits `internal` or `protected internal` properties from a base class in another assembly (CS0122), or for a `file`-local type (CS0234). Such properties are left to the reflection path, and a `file`-local type is mapped by reflection. (#704)
- The `[BulkCopyable]` source generator now emits compilable code for an enum property whose type is nested in a generic type with two or more type arguments, and for `[Column]` / `[Table]` names containing control characters such as a newline (string literals are escaped with Roslyn's `SymbolDisplay.FormatLiteral`). A name containing one of the generator's internal separator characters (U+001C-U+001F) makes the type fall back to the reflection map. (#705)
- The package now depends on the patched `System.Text.Json` 11.0.1 (below `net8.0`) and `Microsoft.Bcl.Cryptography` 11.0.1 (below `net10.0`) instead of the versions affected by CVE-2026-128145 (GHSA-jhxf-6qff-p2jg) that `Microsoft.Data.SqlClient` brings in. (#796)
- The loader no longer allocates `BatchSize`-sized row buffers up front: buffers start at 1,024 rows and grow to `BatchSize` as rows arrive, and a nested-table buffer is created only for the first child and reused across flushes, so a 10-row load with `BatchSize = 1_000_000` allocates about 9 KB instead of about 15 MB. (#607)
- The loader now logs a warning when a mapped type (not `[NotMapped]`) has no column properties, only nested tables, instead of silently bulk-copying its rows with no columns; mark such container types `[NotMapped]`. This becomes an error in the next breaking release. (#735)

### Internal

- Update `Wolfgang.Etl.Abstractions`, `Wolfgang.Etl.TestKit` and `Wolfgang.Etl.TestKit.Xunit` to 0.29.0. No source or test changes were required. (#700)
- `PackageValidationBaselineVersion` advances to 0.11.0 now that the release is on the NuGet CDN, so the next release validates its API surface against what actually shipped. (#702)
- Removed a `using System.Linq;` from `SqlBulkCopyLoader.cs` that became unused when value-type batches stopped going through `Cast<object>()`. (#816)

## [0.11.0] - 2026-12-07

### Added

- Wolfgang.Etl.SqlBulkCopy now also targets net11.0, and its unit tests run on it; the repository builds with the .NET 11 SDK (global.json) and no target framework is removed. (#678)
- `SqlBulkCopyLoader` now logs one warning (event id 107) per record type naming the public properties it skips because their type is not a supported column type, on both the reflection and `[BulkCopyable]` paths; `GeneratedTypeDescriptor` gains `SkippedPropertyNames` and a constructor overload that carries them. (#601)

### Internal

- `PackageValidationBaselineVersion` advances to 0.10.0 now that the package is on the NuGet CDN, so the next release validates its API surface against what actually shipped. (#654)
- Mark the Stryker mutants that no test can observe as equivalent, and test that the constructors pass their `SqlBulkCopyOptions` through to the bulk-copy wrapper. (#414)

## [0.10.0] - 2026-11-23

### Added

- The package now declares itself trim- and Native-AOT-compatible on net8.0 and later (`IsAotCompatible`/`IsTrimmable`), and the `SqlBulkCopyLoader` XML doc examples use the options-based constructor. (#487)
- Add `EtlPipelineSqlBulkCopyExtensions.SqlBulkCopyLoader`, a sink terminator for the `EtlPipeline` fluent chain, so any source (`.From(...)`, a CSV/JSON/XML extractor, ...) can end in a SQL Server bulk insert: `EtlPipeline.Create().From(records).SqlBulkCopyLoader(connection, options).RunAsync()`. (#509)

### Fixed

- `CurrentItemCount` now advances only after a batch has been written to the server (it previously counted items as they were buffered). A progress report can no longer run ahead of the server, and after a failed batch the count excludes that batch, so resuming with `SkipItemCount` does not skip rows that were never written. `MaximumItemCount` still limits accepted items. (#618)
- The source generator now emits `[ExcludeFromCodeCoverage]` on each generated `BulkCopyAccessors_*` type. Coverage tools were instrumenting the generated thunks like hand-written code, both here and in consumer assemblies that mark a type `[BulkCopyable]`. (#400)
- The `[BulkCopyable]` generator now maps only public properties (matching the reflection path), falls back to reflection for a property with both `[NotMapped]` and `[Column]` so the error is reported, and compiles for keyword-named properties. (#611)
- The loader now stops pulling from the source as soon as `MaximumItemCount` is reached, and a null root item or null nested-collection element throws a clear `InvalidOperationException` instead of a `NullReferenceException` inside `SqlBulkCopy`. (#610)
- The package now depends on `System.Security.Cryptography.Pkcs` 9.0.21 instead of the vulnerable 8.0.1/9.0.18 that `Microsoft.Data.SqlClient` brings in (CVE-2026-84008, CVE-2026-70162). (#480)
- `TypeMapReader.GetFieldType` now carries the same `[return: DynamicallyAccessedMembers(PublicFields | PublicProperties)]` annotation as the `DbDataReader` member it overrides (net5.0 and later), clearing the IL2093 trim warning. No behaviour change. (#575)
- With `EnableDataValidation` and the default `ValidationFailureBehavior.Throw`, a nested child (at any depth) that fails validation now throws before any row of its parent's batch is written, instead of after the parent rows were sent. `Skip` is unchanged. (#617)
- The opt-in data-validation path (`EnableDataValidation`) now states its trimming requirement: it uses the reflection-based DataAnnotations `Validator`, so a trimmed or Native-AOT app that enables it must preserve the record type's public properties and validation attributes. The IL2026 trim warnings on the two validation helpers are suppressed with that justification. No behaviour change. (#576)

### Documentation

- Corrected XML docs, README and sample text that no longer matched the code (validation order, progress semantics, table override, pre-action scope). (#612)

### Internal

- The AssemblyVersion comment now cites ETL-Abstractions ADR-0015, the ADR that records the policy. (#636)
- `PackageValidationBaselineVersion` advances to 0.9.0 now that the package is on the NuGet CDN, so the next release validates its API surface against what actually shipped. (#395)
- Dependencies refreshed: Wolfgang.Etl.Abstractions 0.26.1, Microsoft.Bcl.AsyncInterfaces and Microsoft.Extensions.Logging.Abstractions 10.0.13; the package now requires Abstractions 0.26.1 or later. (#490)
- Dependencies refreshed: Wolfgang.Etl.Abstractions 0.28.0 (tests use Wolfgang.Etl.TestKit and TestKit.Xunit 0.28.0); the package now requires Abstractions 0.28.0 or later. (#629)
- Bump `Microsoft.Data.SqlClient` to 7.1.2. (#634)
- Correction (recorded 2026-12-08, #726): as released, 0.10.0 depends on `System.Security.Cryptography.Pkcs`, `Microsoft.Bcl.AsyncInterfaces` and `Microsoft.Extensions.Logging.Abstractions` **11.0.0**, not the 9.0.21 / 10.0.13 stated above; a later Dependabot bump before the release was exempt from changelog fragments and was not recorded.
- The Semgrep SQL-injection waiver for `SqlConnectionCommandExecutor` (which runs the caller's own pre/post-load statement by design) now lives in the Semgrep workflow configuration instead of an inline `nosemgrep` marker. (#502)
- `TypeMap` resolves table and schema overrides with `??`: `TypeMap.Create` already normalizes empty and whitespace overrides to null, so the second whitespace check in each resolver was unreachable. No behaviour change. (#510)

## [0.9.0] - 2026-09-22

### Added

- Built against `Wolfgang.Etl.Abstractions` 0.25.0 (and TestKit / TestKit.Xunit 0.25.0): the base-stage `ReportingInterval` / `MaximumItemCount` / `SkipItemCount` setters are deprecated fleet-wide in favour of the options record, and `IncrementCurrentItemCount(int)` / `IncrementCurrentSkippedItemCount(int)` are available to derived stages. (#347)

### Fixed

- Packages ship one `THIRD-PARTY-NOTICES.md` - the per-package file generated from each project's own NuGet closure - instead of failing to pack (`NU5118`) because the repository-wide file was still added alongside it. (#375)
- Ship `net5.0`, `net6.0` and `net7.0` assemblies: the `netstandard2.0` build, loaded beside the `net5.0`+ `Wolfgang.Etl.Abstractions` asset, would throw `MissingMethodException` on any write to an inherited options-record property (`IsExternalInit` modreq mismatch). Each runtime now gets an assembly compiled against its matching Abstractions asset. (#319)

### Documentation

- `THIRD-PARTY-NOTICES.md` added at the repo root (shipped runtime dependencies with version and licence) and packed into the NuGet package. (#300)

### Internal

- Built against Wolfgang.Etl.Abstractions / ErrorPolicies / TestKit / TestKit.Xunit 0.26.0 (trim- and native-AOT-compatible on net8.0+; no API change from 0.25.0), so the package now requires Abstractions 0.26.0 or later. (#379)
- New `src/.editorconfig`: S1133 (scheduled `[Obsolete]` setters, #317) and S3427 (optional-parameter overlaps with the single-argument constructor that #297 retires) are off for the src project until the 2026-12-15 removal wave, with dated notes. (#365)
- Test code: `[AttributeUsage(AttributeTargets.Method)]` on the two netcoreapp3.1 skip attributes (S3993); an unused `SkippableTheoryAttribute` alias removed. (#366)
- `AssemblyVersion` and `FileVersion` are now derived from `<Version>` (`0.{Minor}.0.0` / `{Version}.0`) instead of hand-pinned, so they can no longer fall behind on a minor bump.
- The options constructor assigns the stage's backing fields directly instead of going through the deprecated setters, so the `CS0618` suppressions that covered those writes are gone. The `BatchSize` (≥ 1) and `BulkCopyTimeout` (≥ 0) guards now also run on the record's init accessors; the two record tests that expected the loader constructor to throw now assert the throw at `new SqlBulkCopyLoaderOptions { … }` and no longer need a SqlConnection. (#345)
- Record the compiler-synthesized members of the shipped records in `PublicAPI.Shipped.txt` (per-TFM files for the covariant `<Clone>$` lines); they were public all along, no surface change. (#320)
- The two Semgrep SQL-injection findings are suppressed at source with a justification: `SqlConnectionCommandExecutor` runs the caller's own statement for pre/post-load custom actions (the same contract as `ExecuteSqlRaw`), and the sample harness passes literals. (#385)
- Review polish: the source generator's Roslyn pin is documented as intentional; no behaviour change.


## [0.8.0] - 2026-09-16

### Changed

- **`logger` is now an optional trailing constructor parameter on `SqlBulkCopyLoader<T>`.**
  `(SqlConnection, ILogger<T> logger)` became `(SqlConnection, ILogger<T>? logger = null)`, and
  passing `null` — or omitting it — resolves to `NullLogger.Instance` instead of throwing
  `ArgumentNullException`. Aligns with the fleet-wide convention already followed by `Etl-DbClient`.

  Not a breaking change: the parameter list is unchanged, so the emitted signature is identical and
  PackageValidation against the published baseline passes. The four-parameter
  `(SqlConnection, SqlBulkCopyOptions, SqlTransaction?, ILogger<T>?)` constructor already conformed
  and is untouched.

- Wolfgang.Etl.Abstractions / TestKit / TestKit.Xunit 0.23.2 → 0.24.0.
- `SqlBulkCopyLoader<T>` no longer implements `ISupportDryRun`, which 0.24.0 removes; `IsDryRun` stays on the
  loader and on the record (`CompatibilitySuppressions.xml`: CP0008).
- The options constructor is the single initialization path: the three existing public constructors and the
  internal test-injection constructor chain into it. No behavioral change.

### Added

- **`SqlBulkCopyLoaderOptions<T>`** — the loader's configuration as a `{ get; init; }` record passed to the new
  `SqlBulkCopyLoader<T>(SqlConnection, SqlBulkCopyLoaderOptions<T>?, SqlTransaction?, ILogger<T>?)` constructor
  (ADR-0009 in Wolfgang.Etl.Abstractions). Every settable loader property has a member of the same name and
  default, `BulkCopyOptions` carries the `SqlBulkCopyOptions` flags, and the record derives from `LoaderOptions`
  so `ReportingInterval`, `SkipItemCount`, `MaximumItemCount` and `ErrorPolicy` are configured there too.
  The options, transaction and logger are all optional, so a logger can be supplied without the rest (#252, #303).

### Deprecated

- The setters of the 13 configurable `SqlBulkCopyLoader<T>` properties (`BatchSize`, `BulkCopyTimeout`,
  `DestinationTableName`, `DestinationSchemaName`, `EnableDataValidation`, `IsDryRun`, `ValidationFailureBehavior`,
  `OnValidationFailed`, `OnNestedValidationFailed`, `PreAction`, `PreLoadCustomAction`, `PostAction`,
  `PostLoadCustomAction`) — `[Obsolete]` on the **setter accessor** (reads stay warning-free), pointing at
  `SqlBulkCopyLoaderOptions<T>`. Nothing is removed; removal follows in a later release
  ([migration guide](docs/migrations/v0.7-to-v0.8.md)).

## [0.7.2] - 2026-08-23

### Changed

- **Zero source-behavior or public-API changes** — same shape as v0.7.1:
  analyzer-noise reduction only. Drop-in replacement for v0.7.1.
- **Post-v0.7.1 alert cleanup (#263, #287)** — the v0.7.1 release PR was
  the first main-target run in that cycle and surfaced 30 alerts vNext
  PRs never ran InspectCode against
  (per `reference_vnext_prs_skip_the_coverage_gate`). All 30 resolved
  across #289 (29 non-protected) and #290 (1 protected):
  - InspectCode: 29 → 0 (fixes-at-source where possible; narrow inline
    `#pragma warning disable/restore` or `// ReSharper disable/restore`
    pairs where the analyzer is TFM-blind or the code shape is
    intentional-per-test)
  - zizmor: 1 → 0 (moved the `excessive-permissions` inline ignore on
    `scorecard.yaml`'s `permissions: read-all` from preceding-line to
    same-line placement — zizmor's rule anchoring is rule-specific)
- **Public API tracking**: three record-inherent `ToString()` overrides
  (`SqlBulkCopyReport`, `PreLoadActionParameters`,
  `PostLoadActionParameters`) newly declared in `PublicAPI.Shipped.txt`.
  Not new consumer surface — the compiler auto-generates these for
  record types; PublicApiAnalyzer newly tracks them.

### Fixed

- No behavior fixes. All alert-resolution edits preserve semantics; the
  test/benchmark/sample changes are narrow scoping comments and one
  regex-timeout hardening (`DocExampleTests` regexes now carry
  `TimeSpan.FromSeconds(5)` for MA0009 compliance).

## [0.7.1] - 2026-08-22

> **Never published.** The 0.7.1 release PR (#286) merged, but `v0.7.1` was never tagged and no 0.7.1
> package exists on NuGet. These changes first shipped in [0.7.2](#072---2026-08-23).

### Changed

- **Zero source-behavior or public-API changes** — this release is entirely
  analyzer-noise reduction, CI hardening, and internal cleanup. Drop-in
  replacement for v0.7.0.
- **Analyzer noise: 999 → 0 code-scanning alerts** (#263). InspectCode 972 → 0,
  Scorecard 22 → 0, zizmor 5 → 0. Landed across #270, #280, #281, #282, #283,
  #284, and #285.
- **Public API surface newly declared** in `PublicAPI.Shipped.txt` (no actual
  new surface):
  - `Wolfgang.Etl.SqlBulkCopy.SourceGenerator.BulkCopyAccessorGenerator` +
    `Initialize` — the source generator's compiler-visible surface, now
    tracked. The generator has always shipped as embedded analyzer content
    inside the main package; nothing changes for consumers.
  - `SqlBulkCopyReport.EqualityContract`, `PreLoadActionParameters.EqualityContract`,
    `PostLoadActionParameters.EqualityContract` — the record-inherent
    getters that PublicApiAnalyzer newly tracks.

### Fixed

- **Internal cleanup in `TypeMap` and `SqlBulkCopyLoader`** — no observable
  behavior change:
  - `TypeMap.cs`: two `x is not null && !string.IsNullOrWhiteSpace(x) ? x : fallback`
    rewrites eliminate the multi-TFM `!` null-forgiving that Sonar's
    TFM-blind rule flagged, without changing what null/whitespace resolves
    to (both still route to the fallback).
  - `TypeMap.cs`: ambiguous-column-name detection loop simplified to
    `foreach (var columnName in columns.Select(c => c.ColumnName))`.
  - `SqlBulkCopyLoader.cs`: removed dead `_options` field that four
    constructors assigned but no method ever read.
  - `SqlBulkCopyLoader.cs`: `PreLoadCustomAction!`/`PostLoadCustomAction!`
    invocations replaced with a locally-captured non-null delegate guarded
    by `?? throw` — defense-in-depth over the validate-then-invoke contract
    if a subclass or future refactor breaks the invariant.
  - `SqlBulkCopyValidationException.cs`: `BuildMessage(object item, ...)` →
    `BuildMessage(object? item, ...)` — makes the `if (item is null)`
    defensive branch align with the contract (the check IS meaningful
    because `BuildMessage` runs from the base-ctor initializer BEFORE the
    ctor body's `ArgumentNullException` fires).
- **Source generator internal cleanup**:
  - `BulkCopyAccessorGenerator.cs`: inner `InheritsMappedProperty` loop
    simplified to `.Any(IsReadableInstanceProperty)`.
  - Polyfill files: `using System.X;` hoisted above `namespace System.Y;`
    declarations, eliminating `RedundantNameQualifier` alerts by scope.

### CI / infrastructure

- **zizmor**: `.zizmor.yml` removed; the two intentional patterns are now
  suppressed via per-line `# zizmor: ignore[rule]` inline comments in the
  workflow files themselves (`pr.yaml` for `dangerous-triggers`,
  `codeql.yaml` for `template-injection`, `scorecard.yaml` for
  `excessive-permissions`).
- **Scorecard**: new `jq`-based SARIF-filter step in `scorecard.yaml`
  strips seven structurally-unfixable rule IDs (`BranchProtectionID`,
  `CIIBestPracticesID`, `CodeReviewID`, `DangerousWorkflowID`,
  `FuzzingID`, `PinnedDependenciesID`, `SASTID`) before the
  code-scanning upload. The public Scorecard badge score is untouched
  (unfiltered results are still `publish_results: true`); only the
  internal alerts list is filtered. Unfiltered SARIF preserved as
  workflow artifact for audit.
- **PublicApiAnalyzer**: SG project now has `PublicAPI.Shipped.txt` +
  `PublicAPI.Unshipped.txt` declaring `BulkCopyAccessorGenerator`,
  replacing an ad-hoc csproj `<NoWarn>RS0016;RS0037</NoWarn>` suppression.
- **Test/sample code cleanup** (44 alerts fixed at source, 5 test files
  annotated with narrow per-file `// ReSharper disable` scoping): deleted
  unused usings across 11 test files, removed redundant qualifiers /
  casts / default arguments, dropped dead defensive guards in
  `BulkLoadShadowWorkloads.GlobalCleanupAsync`, fixed `_setOnlyBacking`
  probe to use `_ = value` discard, added `// ReSharper disable UnusedMember.Local ... // ReSharper restore`
  pairs on probe-holding test files.

## [0.7.0] - 2026-08-14

### Changed

- Adopted **ETL core 0.22.0** — `Wolfgang.Etl.Abstractions` 0.21.0 -> 0.22.0, along with the
  test-only `Wolfgang.Etl.TestKit` / `Wolfgang.Etl.TestKit.Xunit` references. 0.22.0 is the release in
  which the TestKit packages were folded into the ETL-Abstractions repository and now build and ship
  from there. The public API of all four core packages is unchanged.
- Inherited from Abstractions 0.22.0: the `await foreach` sites in `ExtractorBase` and
  `TransformerBase` now use `ConfigureAwait(false)`, removing a sync-over-async deadlock risk for
  consumers on the `net462` and `netstandard2.0` targets that drive the pipeline from a
  synchronization context. No behavioural change on the modern targets.

## [0.6.0] - 2026-08-12

### Fixed

- **Source generator: `[BulkCopyable]` on a type with a non-public property getter
  produced a package that threw on first use.** The descriptor filter accepted any
  readable property, while the accessor emitter additionally required the getter be
  reachable from generated code. A `private`/`protected` getter therefore landed in
  the generated descriptor as a column with **no registered accessor**, and the first
  load threw `InvalidOperationException: No source-generated getter is registered for
  '<Type>.<Property>'. This indicates a source-generator defect.` Opting a working
  type into `[BulkCopyable]` turned it into a hard runtime failure. Such a type now
  falls back to the reflection map — the same path every other ineligible type
  already takes — and the mapping is unchanged.
- **Source generator: two types whose names differed only in `.` vs `_` silently
  disabled generation for the entire compilation.** The identifier-mangling step
  replaced every non-alphanumeric character with `_`, so `Ns.A_B` and `Ns_A.B`
  collapsed to the same name. The generator then added two sources under the same
  hint name and threw, surfacing as
  `warning CS8785: Generator 'BulkCopyAccessorGenerator' failed to generate source`.
  Because a generator that throws contributes **nothing**, *every* `[BulkCopyable]`
  type in that compilation quietly lost its generated accessors and descriptor and
  fell back to reflection — no error, just the AOT-clean path disappearing. Mangled
  names now carry a stable hash suffix. (The hash is FNV-1a rather than
  `string.GetHashCode()`, which is randomized per process on .NET Core and would make
  generated output differ between builds.)
- **Source generator: the same accessor gap applied to nested-table properties.** A
  nested collection property with a non-public getter produced a nested descriptor
  entry with no registered accessor, failing the same way through `NestedTableMap`.
- `ColumnMap`'s descriptor constructor validated nothing, so a null `clrType` slipped
  past the field assignments and surfaced as a `NullReferenceException` from a
  half-constructed instance. Arguments are now validated first and name the offending
  parameter.

### Changed

- **Raised the minimum `Wolfgang.Etl.Abstractions` version from 0.16.0 to 0.21.0.**
  Consumers that pin `Wolfgang.Etl.Abstractions` directly will be moved forward five
  minor versions by this upgrade. Because Abstractions is still pre-1.0, its minor
  releases are permitted to contain breaking changes — review its changelog for
  0.17.0 through 0.21.0 before upgrading if you use those types directly. This
  package's own public API is unchanged.
- Raised the minimum `Microsoft.Bcl.AsyncInterfaces` and
  `Microsoft.Extensions.Logging.Abstractions` versions from 10.0.10 to 10.0.11.
- **Performance (per-row hot path):** `IsDBNull` no longer re-invokes the compiled
  property getter for a cell that `GetValue` already read. `SqlBulkCopy` calls both
  for every nullable column of every row, so the getter ran twice per cell — and value
  types boxed twice. A single-cell memo keyed on `(row, ordinal)` removes the duplicate
  call; advancing the row invalidates it implicitly.
- **Performance:** `TypeMap.QualifiedTableName` is built once during construction
  instead of on every access. It was allocating two escaped identifier strings plus an
  interpolation each time, and is read at least once per batch and again per nested
  batch. `TypeMap` is immutable and cached, so the value cannot go stale.
- Nested-table mapping and duplicate-column detection no longer allocate an
  anonymous-type instance per candidate property, nor a full grouping structure to
  answer a yes/no question. Behaviour, resulting maps and error messages are unchanged.

### Documentation

- Replaced unfilled template scaffolding on the published documentation site — the
  docs landing page was rendering the literal text `{{PROJECT_NAME}}`, and the Getting
  Started and Introduction pages contained placeholder comments instead of content.
- Corrected the README and CONTRIBUTING analyzer count (7 → 8; the list omitted
  `Microsoft.CodeAnalysis.PublicApiAnalyzers`), the build prerequisite (.NET 8.0 SDK →
  .NET 10.0 SDK, with an explanation of why the SDK must be newer than the oldest
  supported target), two broken documentation links, and the `format.ps1` path.
- Corrected the progress-reporting description: `SqlBulkCopyReport` exposes rows
  written, rows skipped and batch count. It does **not** currently populate elapsed
  time, despite previously being documented as doing so.
- Documented the data-validation feature (`EnableDataValidation`,
  `ValidationFailureBehavior`, `OnValidationFailed`, `OnNestedValidationFailed`),
  which shipped without a README entry.
- Corrected the release-setup guide, which still described configuring a
  `NUGET_API_KEY` secret that the pipeline no longer uses (publishing is via NuGet
  Trusted Publishing / OIDC), the reproducible-build guide, and the ADR index.
- Corrected several XML doc comments whose stated behaviour had diverged from the
  code, including exception contracts on `GeneratedTypeDescriptor`,
  `TypeMapReader.GetOrdinal` and the loader's internal constructor.

### Internal

- Mutation-testing score raised to **87.22 %** with the regression gate enabled
  (`break` threshold 80); accept-category mutants are excluded via configuration and
  documented in `docs/mutation-testing-triage.md`.
- Added snapshot tests (Verify) covering generated SQL identifier quoting — including
  the `]]`-escaping of a bracket inside an identifier — and exception-message
  formatting under a non-invariant culture.
- Integration tests now run on the Linux CI stage against a real SQL Server container
  and fail loudly when Docker is unavailable there, instead of being scheduled onto
  runners that cannot host Linux containers.
- The release pipeline now runs the same secret and static-security scans as pull
  requests before publishing, and the per-PR benchmark workflow reports real results
  (its filter previously matched nothing).


## [0.5.0] - 2026-08-09

### Added

- **Native AOT support via source-generated accessors.** Mark a record
  `[BulkCopyable]` to have the bundled source generator emit its property getters
  and enum→underlying converters at compile time; the loader prefers them over
  the runtime `Expression.Compile` getter, keeping the marked type's hot path
  free of runtime IL emission (`net5.0`+). When the type and its entire
  nested-table graph are `[BulkCopyable]` and eligible, the generator
  additionally emits a full compile-time type descriptor — including any nested
  tables — so the runtime builds the entire column map with **no** reflection
  over the type; the reflection path remains the fallback and produces
  the identical map (guarded by a conformance test). Opt-in and additive —
  unmarked types are unchanged, and the generator ships inside the existing
  package (no second NuGet). New public API: `BulkCopyableAttribute`,
  `GeneratedAccessorRegistry`, and the `GeneratedColumnDescriptor` /
  `GeneratedNestedTableDescriptor` / `GeneratedTypeDescriptor` /
  `GeneratedTypeMapRegistry` descriptor infrastructure the generated code
  registers. See
  [ADR 0006](docs/adr/0006-source-generated-property-accessors.md).
- **Dry-run support (`ISupportDryRun`).** Set `IsDryRun = true` on
  `SqlBulkCopyLoader<TRecord>` to validate a pipeline against real data without
  writing to SQL Server: the loader still enumerates the source, applies
  `SkipItemCount` / `MaximumItemCount`, runs validation, increments progress, and
  logs — but performs no SQL side effects (the pre-/post-action and the bulk
  insert are all skipped). New public API:
  `SqlBulkCopyLoader<TRecord>.IsDryRun`. ([#121](https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/issues/121))

### Changed

### Deprecated

### Removed

### Fixed

### Security

- **SLSA build-provenance attestation on release.** Every published `.nupkg` /
  `.snupkg` now carries a Sigstore keyless build-provenance attestation bound to
  this repo's GitHub OIDC identity, verifiable with `gh attestation verify` —
  proving the package was built by the release workflow at a specific commit and
  not altered afterward. No code-signing certificate required. See `SECURITY.md`.

## [0.4.0] - 2026-07-16

CI/CD hardening, test-quality tooling, and docs. **No change to the shipped
library API or behavior** — the compiled assembly and its dependencies are
identical to 0.3.0. Everything here is repo infrastructure and internal test
strengthening.

### Added

- Benchmark-result charts published to the docs site: the `benchmarks.yaml`
  workflow runs the BenchmarkDotNet project on each push to `main` and renders
  an interactive trend at `/dev/bench/` on gh-pages.
- `REPRODUCIBLE-BUILD.md` — a consumer guide to the deterministic-build
  guarantee and how to independently verify a released assembly.
- OpenSSF Scorecard badge in the README plus a documented supply-chain score
  floor in `SECURITY.md`.

### Changed

- `workflow-security.yaml` now **gates** PRs on new high-severity zizmor
  findings (previously advisory-only), with a non-empty-SARIF guard against
  false greens; accepted findings are suppressed in `.zizmor.yml`.
- Test-suite strengthening: additional boundary/guard tests raised the Stryker
  mutation score (67.96% → 70.63%), and one dead test helper was removed.

## [0.3.0] - 2026-07-15

Test-quality and performance-engineering tooling. **No change to the shipped
library API or behavior** — the compiled assembly is functionally identical to
0.2.0 (aside from an added `InternalsVisibleTo` for the benchmark project). This
release adds the internal benchmark/sample harnesses and mutation-testing
infrastructure that guard the library's performance and test rigor.

### Added

- `benchmarks/Wolfgang.Etl.SqlBulkCopy.Benchmarks` — a BenchmarkDotNet baseline
  project covering the compiled property getters, the end-to-end load path (via
  an in-process no-op wrapper), and the `SliceList` batching fast-path.
- `samples/Wolfgang.Etl.SqlBulkCopy.ShadowWorkloads` — realistic shadow
  workloads (bulk load, validation, and `PreAction.TruncateTable`) that exercise
  the loader against a real SQL Server via Testcontainers; doubles as usage
  documentation.
- Stryker.NET mutation-testing configuration (`stryker-config.json`), enabling
  the canonical weekly mutation run; baseline mutation score recorded and
  surviving mutants triaged.
- Nightly shadow-workload perf-regression workflow (`shadow.yaml`) that replays
  the sample workloads, publishes a trend to gh-pages under `dev/shadow/`, and
  fails + files an issue on a latency regression beyond threshold.
- Code-coverage trend graph published to the docs site under `/coverage/`.

### Changed

- Dropped the redundant `_Async` suffix from test method names across the unit
  and integration suites for naming consistency (test-only; no shipped change).

## [0.2.0] - 2026-07-13

Documentation, examples, and supply-chain tooling. **No change to the shipped
library API or behavior** — the compiled assembly is functionally identical to
0.1.0; this release adds consumer-facing docs/samples and hardens the build's
security posture.

### Added

- `examples/BulkLoadQuickstart` — a runnable end-to-end consumer sample:
  attribute-driven column mapping, `BatchSize` / `BulkCopyTimeout`,
  `PreAction.TruncateTable`, and `LoadAsync(source, progress)` with live
  per-batch progress reporting.
- Architecture Decision Records under `docs/adr/` capturing the non-obvious
  design decisions (SDK-wrapper isolation, async-only enforcement, compiled
  property getters + the Native-AOT limitation, AssemblyVersion policy).
- Migration-guide convention + template under `docs/migrations/`, established
  proactively so the first breaking release ships a guide written during its
  own PR.

### Security

- Supply-chain and build-integrity CI: OSSF Scorecard analysis, transitive
  dependency license audit, GitHub Actions workflow linting (actionlint +
  zizmor), and cross-runner build-reproducibility verification. The release
  pipeline already emits a CycloneDX SBOM per package.

## [0.1.0] - 2026-07-09

Initial release.

### Added

- `SqlBulkCopyLoader<T>` — a `LoaderBase<T, SqlBulkCopyReport>` implementation that streams `IAsyncEnumerable<T>` into SQL Server via `Microsoft.Data.SqlClient.SqlBulkCopy`. Multi-targeted for `net462`, `net481`, `netstandard2.0`, `net8.0`, and `net10.0`.
- Type-driven column mapping via `TypeMap` / `ColumnMap` — reads `[Table]` / `[Column]` / `[NotMapped]` attributes; ignores properties without a getter.
- Nested-table support via `NestedTableMap` — recursively writes child collections to their own tables inside the same bulk-copy session.
- Pre/post-load actions:
  - `PreAction` — `None`, `DeleteAllRecords`, `TruncateTable`, `CustomAction`.
  - `PostAction` — `None`, `CustomAction`.
  - `PreLoadActionParameters` / `PostLoadActionParameters` hand the custom-action delegate the connection, transaction, schema/table names, timeout, column list, and logger.
- Progress reporting via `SqlBulkCopyReport` (extends the Abstractions `ProgressReport`) — batch count, rows written, elapsed time.
- Constructors:
  - `SqlBulkCopyLoader(SqlConnection)`
  - `SqlBulkCopyLoader(SqlConnection, ILogger<SqlBulkCopyLoader<T>>)`
  - `SqlBulkCopyLoader(SqlConnection, SqlBulkCopyOptions, SqlTransaction?, ILogger<SqlBulkCopyLoader<T>>? = null)`
- `SqlBulkCopyValidationException` for column-map / type-map validation failures.
- Async-only I/O — banned-symbol analyzer enforces `WriteToServerAsync` / `ExecuteNonQueryAsync`; no sync fallbacks.

[Unreleased]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.12.0...HEAD
[0.12.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.7.2...v0.8.0
[0.7.2]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.7.0...v0.7.2
[0.7.1]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.7.0...38b6580
[0.7.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/releases/tag/v0.1.0
