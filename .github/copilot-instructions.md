# Copilot Coding Agent Instructions

## Repository Summary

`Wolfgang.Etl.SqlBulkCopy` is a **shipping .NET library** (published to NuGet) that
loads an `IAsyncEnumerable<TRecord>` into Microsoft SQL Server via `SqlBulkCopy`.
Schema, table and column mapping are derived from the record type's attributes, so
consumers write no manual `ColumnMappings`. It builds on
[Wolfgang.Etl.Abstractions](https://github.com/Chris-Wolfgang/ETL-Abstractions).

**Repository Type**: Library (ships one NuGet package)
**Package ID**: `Wolfgang.Etl.SqlBulkCopy`
**Target Frameworks**: `net462;net481;netstandard2.0;net5.0;net6.0;net7.0;net8.0;net10.0;net11.0`
**Primary Language**: C#
**Solution**: `ETL-SqlBulkCopy.slnx` (XML solution format — there is no `.sln`)

## Build and Validation Instructions

### Prerequisites

- **.NET 11 SDK.** Required to build — `global.json` pins `11.0.100` (`latestFeature`
  roll-forward) and the library targets `net11.0`, so older SDKs cannot build the repo.
  This is a build requirement only; consumers can target any shipped TFM (.NET 5 through 11,
  `netstandard2.0`, .NET Framework 4.6.2+).
- The CLI tools CI uses (ReportGenerator, DevSkim, DocFX, Stryker, ...) are pinned in
  `.config/dotnet-tools.json`. Run `dotnet tool restore`; never install them globally,
  or your results differ from the gate's.

### Build Process

Always restore first. Build and test in **Release** — analyzers run in both
configurations, but `TreatWarningsAsErrors` is set for Release only
(`Directory.Build.props`), so a Debug build can pass with warnings that fail CI.

```powershell
dotnet restore
dotnet build --no-restore --configuration Release
dotnet test --configuration Release
```

Before pushing, run the local mirror of the PR pipeline:

```powershell
pwsh ./scripts/build-pr.ps1
```

Formatting is a local convention - CI does not run `dotnet format`; run it before pushing:

```powershell
pwsh ./scripts/format.ps1
```

## Repository Layout

| Path | Contents |
|---|---|
| `src/Wolfgang.Etl.SqlBulkCopy/` | The library. |
| `src/Wolfgang.Etl.SqlBulkCopy.SourceGenerator/` | Roslyn incremental generator emitting compile-time property accessors for `[BulkCopyable]` types. Packed **into the same NuGet package** as an analyzer — it is not shipped separately. |
| `tests/Wolfgang.Etl.SqlBulkCopy.Tests.Unit/` | Main unit suite; gates the coverage threshold. |
| `tests/Wolfgang.Etl.SqlBulkCopy.Tests.Integration/` | Testcontainers + real SQL Server. Runs on the **Linux** CI stage only (Windows/macOS runners can't run Linux containers). |
| `tests/Wolfgang.Etl.SqlBulkCopy.Tests.DocExamples/` | Compiles every XML-doc `<example><code>` block via Roslyn — guards against doc rot. |
| `tests/Wolfgang.Etl.SqlBulkCopy.Tests.Generator/` | Runs the `[BulkCopyable]` source generator through `CSharpGeneratorDriver` over in-memory source and asserts the generated code compiles; `net10.0` only. |
| `tests/Wolfgang.Etl.SqlBulkCopy.Tests.Fuzz/` | CsCheck property-based tests (weekly schedule). |
| `tests/Wolfgang.Etl.SqlBulkCopy.Tests.Concurrency/` | Coyote systematic-concurrency tests (weekly schedule). |
| `tests/Wolfgang.Etl.SqlBulkCopy.AotSmoke/` | A `net10.0` **executable** (not a test project) published Native-AOT to prove the mapping path is AOT-clean. |
| `benchmarks/` | BenchmarkDotNet suite. |
| `samples/`, `examples/`, `tools/` | Supporting projects, not shipped. |
| `docfx_project/` | DocFX source for the published docs site. |
| `docs/` | Hand-written docs: ADRs, migration guides, workflow/security notes. **Not** generated output — DocFX emits to `docfx_project/_site`. |
| `scripts/` | `build-pr.ps1` (local PR gate), `changelog.ps1` (fragments, see `changelog/unreleased/README.md`), `tfm-parity.ps1`, `third-party-notices.ps1`, `format.ps1`, `pin-actions.ps1`, `restack.ps1`, `security-alerts.ps1`, `Setup-Labels.ps1`, `upgrade.ps1`, `Validate-DocsDeploy.ps1`. The first four are protected files. |

## Code Standards

Repository-wide conventions (see `CONTRIBUTING.md` and the root `.editorconfig`):

- **Allman braces**, 4-space indent, file-scoped namespaces.
- **3 blank lines** between members (constructors, methods, properties).
- Multi-line argument lists put the opening paren on the same line, each argument
  indented on its own line, and the closing paren on its own line.
- New test names are sentences that state the behaviour, words joined by `_`
  (`A_dry_run_issues_no_built_in_pre_action_SQL`). Existing
  `MethodUnderTest_when_condition_expected_result` names are fine; do not rename them.
- **Async-only**: `BannedSymbols.txt` blocks synchronous I/O, `Task.Wait()`,
  `Task.Result` and `Thread.Sleep`. Every `await` in shippable code carries
  `ConfigureAwait(false)` — including `await foreach`, which `CA2007` does not flag.
- Public API changes must be reflected in `PublicAPI.Shipped.txt` /
  `PublicAPI.Unshipped.txt` or `PublicApiAnalyzers` fails the build (RS0016/RS0017).

Eight analyzer sets are active: the SDK's built-in **Microsoft.CodeAnalysis.NetAnalyzers**
plus seven `PackageReference`s in `Directory.Build.props` — Roslynator, AsyncFixer,
Microsoft.VisualStudio.Threading.Analyzers, Microsoft.CodeAnalysis.BannedApiAnalyzers,
Meziantou.Analyzer, SonarAnalyzer.CSharp, and Microsoft.CodeAnalysis.PublicApiAnalyzers.

## CI/CD

`.github/workflows/` holds **24** workflows. The ones that gate day-to-day work:

- **`pr.yaml`** — the main gate. Five test stages: Stage 1 Linux (tests +
  coverage gate + the Docker-backed integration tests), Stage 2 Windows (.NET
  Framework + modern TFMs), Stage 3 macOS, Stage 4 Linux ARM64, Stage 5 Windows ARM64
  (see `CONTRIBUTING.md`). Also runs gitleaks, DevSkim and InspectCode.
  Runs on `pull_request`, so a PR is validated with its own files.
- **`protected-files.yaml`** — the protected-configuration-file guard, the only
  `pull_request_target` workflow (it never checks out PR code). It fails any PR that
  changes a protected file (`.editorconfig`, `Directory.Build.*`, `BannedSymbols.txt`,
  `*.globalconfig`, `*.ruleset`, `.github/workflows/*`, ...) together with anything
  else — those need their own maintainer-reviewed PR. See `docs/WORKFLOW_SECURITY.md`.
- **`release.yaml`** — triggered by pushing a `v*` tag (`push: tags: ['v*']`; never click
  **Publish release** in the UI); packs, validates, publishes
  to NuGet via **Trusted Publishing (OIDC — no API-key secret)**, attests SLSA
  provenance, calls `docfx.yaml`, then attaches the assets to a draft release and publishes it
  (immutable-ready). It runs from the **tag's** commit, not `main`.
- Scheduled/specialised: `codeql`, `scorecard`, `stryker` (mutation), `fuzz`,
  `concurrency`, `benchmarks`, `pr-benchmarks`, `aot-smoke`, `sourcelink`,
  `reproducible-build`, `cross-platform-differential`, `license-audit`,
  `actions-audit`, `semgrep`, `sbom`, `security-alerts`, `build-all-versions`,
  `gc-profile`, `shadow`, `docfx`, `copilot-code-review`.

### Branch flow

PRs target `main` directly (a stacked PR targets the PR below it), and releases are
cut from `main`. There is no integration branch.

## Guidance for Agents

- **Verify before asserting.** These instructions can drift; the repository is the
  source of truth. If something here contradicts what you observe in the tree,
  trust the tree and fix this file.
- Build and test in **Release**, not Debug.
- Do not edit protected configuration files as part of an unrelated change — the PR
  guard fails any PR that mixes them with other files, and nothing can bypass it. Put
  the protected change in its own PR.
- When changing the public surface, update the `PublicAPI.*.txt` files in the same
  commit.
- When adding an `<example>` to an XML doc, make sure it compiles — `Tests.DocExamples`
  compiles every one of them.
