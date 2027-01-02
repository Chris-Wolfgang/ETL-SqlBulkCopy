# Release Workflow Setup Guide

This guide explains how to configure a repository to use the standard `release.yaml` workflow. The same checklist applies whether you are bootstrapping a new repo from `repo-template` or auditing an existing one.

## Overview

The release workflow triggers when you **push a `v*` tag** (`push: tags: ['v*']`) and implements a comprehensive validation and automatic deployment process that:
- ✅ Tests all target frameworks per test project on Windows
- ✅ Enforces the coverage gate: 95% line coverage for production assemblies, 100% for test assemblies
- ✅ Validates NuGet package integrity with smoke tests
- ✅ Automatically publishes to NuGet.org after validation passes
- ✅ Eliminates duplicate build work for faster releases
- ✅ Attaches every asset to a **draft** release and only then publishes it, so the release is complete before it becomes immutable

## Required Configuration

Complete the following one-time setup so that the workflow can publish releases:

### NuGet publishing — no API-key secret required

This repository publishes via **NuGet Trusted Publishing (OIDC)**. There is no
`NUGET_API_KEY` secret to create, rotate, or expire: `release.yaml` requests an
OIDC token (`permissions: id-token: write`) and `NuGet/login` exchanges it for a
temporary, short-lived API key scoped to this repository.

**One-time setup on NuGet.org:** register this repository as a trusted publisher
for the `Wolfgang.Etl.SqlBulkCopy` package (NuGet.org → Account → Trusted
Publishing), matching the owner, repository, and workflow file name.

> **If you are following an older copy of this guide:** any instruction to add a
> `NUGET_API_KEY` repository secret is obsolete. The publish step ignores it.

### Verify Branch Protection Rules

**Location:** Settings → Branches → main (or Settings → Rules → Rulesets)

> **Note:** This repository ships no ruleset script. Configure the settings below manually, or via `gh api` against the rulesets endpoint.

Ensure the following settings are enabled:

- ✅ **Require a pull request before merging**
  - **Single developer repos:** 0 approvals (default)
  - **Multi-developer repos:** 1+ approvals (recommended)
- ✅ **Require status checks to pass before merging**
  - The required checks are listed in `CONTRIBUTING.md` (Protected Files Guard,
    Detect .NET Projects, the test stages, DevSkim, CodeQL, gitleaks and the Native AOT
    consumer); the branch ruleset on GitHub is the source of truth for their exact names.
- ✅ **Require branches to be up to date before merging**
- ✅ **Require conversation resolution before merging**
- ✅ **Do not allow bypassing the above settings** (recommended, even for admins)
- ✅ **Restrict deletions**
- ✅ **Require linear history** (optional but recommended)

**What this does:** Ensures all code merged to `main` has passed comprehensive validation, preventing broken releases.

## Testing the Release Workflow

After completing the setup, test the workflow by pushing a prerelease tag. The tag has to match the csproj: set `<Version>0.0.1-test</Version>` under `src/` and tag `v0.0.1-test`, or the run stops at the version check.

1. Push the tag. `release.yaml` triggers on `push: tags: ['v*']`, attaches the assets to a draft release, and only then publishes it. Either:
   - **CLI:** `git tag v0.0.1-test origin/main` then `git push origin v0.0.1-test`. The workflow creates the draft with generated notes.
   - **UI notes first:** on the **Releases** page choose **Draft a new release**, enter the tag targeting `main`, write the title and notes, and click **Save draft** (*not* **Publish release**). Then push the tag as above; the workflow reuses your draft and appends the generated notes.
2. Do **not** click **Publish release** in the UI. A release published from the UI fails the first step of `validate-release` by design: an immutable release cannot take assets after it is published.
3. A tag containing `-` (such as `v0.0.1-test`) is published as a prerelease. Only the highest stable `vX.Y.Z` tag becomes latest: a prerelease, or a patch on an older line, gets its own `versions/<tag>/` docs but does not replace the site root, `versions/latest/` or GitHub's "Latest" release.

### Expected Workflow Behavior

1. **Job 1: validate-release** (3-10 minutes)
   - Runs all framework tests with coverage
   - Enforces the coverage gate (95% production, 100% test assemblies)
   - Uploads coverage report
   - ✅ Auto-passes if tests succeed

2. **Job 2: pack-and-validate** (2-5 minutes)
   - Packs NuGet packages
   - Performs smoke test installation
   - Uploads packages as artifacts
   - ✅ Auto-passes if packages are valid

3. **Job 3: publish-nuget** (1-2 minutes)
   - Exchanges the workflow's OIDC token for a temporary NuGet API key
   - Publishes packages to NuGet.org automatically (`--skip-duplicate`)
   - ✅ Auto-completes when the package is accepted or already present

Additional jobs run alongside these: `verify-docs-build`, `aot-smoke` (calls `aot-smoke.yaml`; a
release gate — `publish-nuget` depends on it), `trigger-docs` (builds and deploys
the versioned documentation), `attest-build-provenance` (SLSA provenance
attestation via Sigstore), and `update-release-artifacts` (attaches the packages, SBOM, reproducible-build manifest and zipped
coverage report to the draft release, then publishes it and reports whether it is immutable).

### Monitoring the Workflow

- **Actions Tab:** Shows workflow progress in real-time
- **Artifacts:** Each job uploads artifacts (coverage reports, packages)
- **Releases:** the assets are attached to the draft release by `update-release-artifacts`, which then publishes it

## Troubleshooting

### NuGet publish fails to authenticate

**Problem:** The `publish-nuget` job fails when exchanging the OIDC token.

**Solution:**
1. Confirm the package's Trusted Publishing policy on NuGet.org matches this
   repository owner, name, **and** workflow file (`release.yaml`).
2. Confirm the job still declares `permissions: id-token: write` — without it no
   OIDC token is issued.
3. Choose **Re-run failed jobs** in the Actions tab (do not re-push the tag or publish the release from the UI). Never choose **Re-run all jobs** once the package is on NuGet.org: that builds a different package for the same version, and the workflow refuses to attest or attach it.

There is no API-key secret involved, so "secret not configured" is not a failure
mode of this pipeline.

### Tests Fail on Specific Framework

**Problem:** Tests pass on some frameworks but fail on others (e.g., net462).

**Solution:**
1. Check the test logs for framework-specific issues
2. Fix compatibility issues in your code
3. Test locally: `dotnet test --framework net462`
4. Push the fix, then delete the draft release and the tag, then push the tag again on the fixed commit (re-running the workflow only rebuilds the old tagged commit)

### Coverage Below the Threshold (95% production, 100% test assemblies)

**Problem:** Workflow fails at coverage validation step.

**Solution:**
1. Review `CoverageReport/Summary.txt` artifact
2. Add tests for uncovered code paths
3. Ensure tests run on all frameworks
4. Push the fix, then delete the draft release and the tag, then push the tag again on the fixed commit (re-running the workflow only rebuilds the old tagged commit)

### Smoke Test Fails to Install Package

**Problem:** Package packs successfully but fails smoke test installation.

**Solution:**
1. Check package dependencies in `.csproj`
2. Verify framework compatibility in `<TargetFrameworks>`
3. Test locally: `dotnet pack` then try installing in a test project
4. Fix the packaging issue, then delete the draft release and the tag, then push the tag again on the fixed commit (re-running the workflow only rebuilds the old tagged commit)

### Assets Not Attached to the Release

**Problem:** `update-release-artifacts` fails with "already published", or `validate-release` fails at its first step.

**Solution:** The workflow only uploads to a *draft*. Either failure means the release was published before the workflow attached the assets (for example with **Publish release** in the UI); an immutable release cannot take assets after that. Delete the release and the tag, then push the tag again. Turn on **Immutable releases** (Settings → General → Releases) so the publish step reports the release as immutable.

## Production Release Checklist

Before pushing a production release tag (e.g., `v1.0.0`):

- [ ] All tests pass on all platforms (pr.yaml workflow)
- [ ] Code coverage meets the gate (95% production, 100% test assemblies)
- [ ] Security scan shows no critical issues
- [ ] Version numbers updated in `.csproj` files
- [ ] `CHANGELOG.md` updated with release notes (if applicable)
- [ ] All PRs merged to `main` branch
- [ ] Local build succeeds: `dotnet build --configuration Release`
- [ ] Local tests pass: `dotnet test --configuration Release`

**Create a production release:**
1. Push the tag: `git tag v1.0.0 origin/main` then `git push origin v1.0.0`. The workflow creates a draft release with generated notes, attaches the assets and publishes it as latest.
2. To write the notes yourself first: on the **Releases** page choose **Draft a new release**, enter the tag `v1.0.0` targeting `main`, add a title and notes (the new CHANGELOG section is a good body) and click **Save draft**. Then push the tag as in step 1; the workflow reuses your draft.
3. Never click **"Publish release"** in the UI — the workflow publishes the release itself once the assets are attached.

**After workflow completes:**
- [ ] Verify packages appear on NuGet.org
- [ ] Test installing package from NuGet.org in a clean project
- [ ] Announce release (if applicable)

## Workflow Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  Trigger: push of a v* tag (git push origin vX.Y.Z)         │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│  Job 1: validate-release (Windows)                          │
│  • Restore & Build                                          │
│  • Test all frameworks (net5.0-10.0, net462-481)           │
│  • Collect coverage                                         │
│  • Enforce the 95% coverage gate                            │
│  • Upload coverage artifacts                                │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼ (only if tests pass)
┌─────────────────────────────────────────────────────────────┐
│  Job 2: pack-and-validate (Windows)                         │
│  • Restore & Build (fresh)                                  │
│  • Pack NuGet packages                                      │
│  • Smoke test installation                                  │
│  • Upload package artifacts                                 │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼ (only if packing succeeds)
┌─────────────────────────────────────────────────────────────┐
│  Job 3: publish-nuget (Windows)                             │
│  • Download packages                                        │
│  • Exchange OIDC token for a temporary NuGet key            │
│  • Publish to NuGet.org automatically                       │
└─────────────────────────────────────────────────────────────┘
```

## Key Improvements Over Previous Workflow

| Issue | Before | After |
|-------|--------|-------|
| **Framework Coverage** | Default framework only | All frameworks (net5.0-10.0, net462-481) |
| **Code Coverage** | Not enforced | 95% gate (100% for test assemblies) |
| **Package Validation** | None | Smoke test installation |
| **Deployment** | Incomplete publish script | Automatic publishing after validation |
| **GitHub Releases** | Not used as trigger | Tag push; assets attached to a draft, then published (immutable-ready) |
| **Build Efficiency** | Duplicate builds in each job | Build once per job with dependencies |
| **Test Logging** | No logger parameter | Console logging with verbosity |
| **Permissions** | Read-only | Write access for releases |

## Support

If you encounter issues not covered in this guide:

1. Check the Actions tab of this repository on GitHub for detailed logs
2. Review artifacts uploaded by failed jobs
3. Consult the [GitHub Actions documentation](https://docs.github.com/en/actions)
4. Open an issue in this repository with:
   - Workflow run URL
   - Error message and logs
   - Steps to reproduce
