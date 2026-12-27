window.BENCHMARK_DATA = {
  "lastUpdate": 1798352247935,
  "repoUrl": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy",
  "entries": {
    "Mutation score": [
      {
        "commit": {
          "author": {
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang",
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "9e116de310f4c527f3662ff0f11b45c274eee0d3",
          "message": "fix(tests): clear the six InspectCode alerts in SourceLinkPdbTests (#411)\n\nAll six are in the new SourceLink test file and all are genuine, so each is fixed\nrather than suppressed.\n\nShortLivedHttpClient + UsingStatementResourceInitialization (both at the same\nline) share one fix: the per-call `using var http = new HttpClient { Timeout = ... }`\nbecomes a static readonly field. HttpClient is thread-safe, a long-lived instance\nis the documented way to avoid socket exhaustion, and moving it out of the method\nremoves the `using` statement whose object initializer was the disposal hazard -\nif a property setter threw, the client would not have been disposed.\n\nRedundantSuppressNullableWarningExpression and S8969 are the same defect reported\nby two tools: the `uri!` null-forgiving operator after `Uri.TryCreate`. Both said\nthe compiler already knows the expression is non-null, and a Release build with\nTreatWarningsAsErrors confirms it - no CS8602 after removing the `!`.\n\nRedundantUsingDirective on `using System.Net.Http;` is a true positive here, not\nthe usual TFM-blind false positive: this project is single-TFM net10.0 with\nImplicitUsings enabled, and System.Net.Http is in the SDK's implicit set. Verified\nby building after removing it.\n\nS125 (\"remove this commented out code\") pointed at explanatory prose, not code.\nThe trigger was a line ending in a semicolon mid-sentence, so the fix is to end\nthe sentence with a full stop and capitalise the next word. Rewording beats a\nsuppression: the comment reads better and the signal that misled the analyser is\ngone.\n\nVerified: Release build 0 warnings / 0 errors; 3/3 tests pass.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-25T00:35:52Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/9e116de310f4c527f3662ff0f11b45c274eee0d3"
        },
        "date": 1790490529257,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score",
            "value": 83.85,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang",
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "9e116de310f4c527f3662ff0f11b45c274eee0d3",
          "message": "fix(tests): clear the six InspectCode alerts in SourceLinkPdbTests (#411)\n\nAll six are in the new SourceLink test file and all are genuine, so each is fixed\nrather than suppressed.\n\nShortLivedHttpClient + UsingStatementResourceInitialization (both at the same\nline) share one fix: the per-call `using var http = new HttpClient { Timeout = ... }`\nbecomes a static readonly field. HttpClient is thread-safe, a long-lived instance\nis the documented way to avoid socket exhaustion, and moving it out of the method\nremoves the `using` statement whose object initializer was the disposal hazard -\nif a property setter threw, the client would not have been disposed.\n\nRedundantSuppressNullableWarningExpression and S8969 are the same defect reported\nby two tools: the `uri!` null-forgiving operator after `Uri.TryCreate`. Both said\nthe compiler already knows the expression is non-null, and a Release build with\nTreatWarningsAsErrors confirms it - no CS8602 after removing the `!`.\n\nRedundantUsingDirective on `using System.Net.Http;` is a true positive here, not\nthe usual TFM-blind false positive: this project is single-TFM net10.0 with\nImplicitUsings enabled, and System.Net.Http is in the SDK's implicit set. Verified\nby building after removing it.\n\nS125 (\"remove this commented out code\") pointed at explanatory prose, not code.\nThe trigger was a line ending in a semicolon mid-sentence, so the fix is to end\nthe sentence with a full stop and capitalise the next word. Rewording beats a\nsuppression: the comment reads better and the signal that misled the analyser is\ngone.\n\nVerified: Release build 0 warnings / 0 errors; 3/3 tests pass.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-25T00:35:52Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/9e116de310f4c527f3662ff0f11b45c274eee0d3"
        },
        "date": 1791101619630,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score",
            "value": 83.59,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "b00d80b9b4faa57a57e58cf81ad4d950c9599f1f",
          "message": "build(deps): bump the github-actions group across 1 directory with 5 updates (#462)\n\nBumps the github-actions group with 5 updates in the / directory:\n\n| Package | From | To |\n| --- | --- | --- |\n| [github/codeql-action/upload-sarif](https://github.com/github/codeql-action) | `4.38.1` | `4.38.3` |\n| [github/codeql-action/init](https://github.com/github/codeql-action) | `4.38.1` | `4.38.3` |\n| [github/codeql-action/analyze](https://github.com/github/codeql-action) | `4.38.1` | `4.38.3` |\n| [actions/upload-artifact](https://github.com/actions/upload-artifact) | `7.0.1` | `7.0.2` |\n| [actions/download-artifact](https://github.com/actions/download-artifact) | `8.0.1` | `8.0.2` |\n\n\n\nUpdates `github/codeql-action/upload-sarif` from 4.38.1 to 4.38.3\n- [Release notes](https://github.com/github/codeql-action/releases)\n- [Changelog](https://github.com/github/codeql-action/blob/main/CHANGELOG.md)\n- [Commits](https://github.com/github/codeql-action/compare/1c5b675653bb5c22dbe9b12b556ec555138e09fd...24c54180a607b1449ed407dd24f251e4e9147c8d)\n\nUpdates `github/codeql-action/init` from 4.38.1 to 4.38.3\n- [Release notes](https://github.com/github/codeql-action/releases)\n- [Changelog](https://github.com/github/codeql-action/blob/main/CHANGELOG.md)\n- [Commits](https://github.com/github/codeql-action/compare/1c5b675653bb5c22dbe9b12b556ec555138e09fd...24c54180a607b1449ed407dd24f251e4e9147c8d)\n\nUpdates `github/codeql-action/analyze` from 4.38.1 to 4.38.3\n- [Release notes](https://github.com/github/codeql-action/releases)\n- [Changelog](https://github.com/github/codeql-action/blob/main/CHANGELOG.md)\n- [Commits](https://github.com/github/codeql-action/compare/1c5b675653bb5c22dbe9b12b556ec555138e09fd...24c54180a607b1449ed407dd24f251e4e9147c8d)\n\nUpdates `actions/upload-artifact` from 7.0.1 to 7.0.2\n- [Release notes](https://github.com/actions/upload-artifact/releases)\n- [Commits](https://github.com/actions/upload-artifact/compare/043fb46d1a93c77aae656e7c1c64a875d1fc6a0a...cf430e030ddbb5b0abf93d22962f4752f3646cd9)\n\nUpdates `actions/download-artifact` from 8.0.1 to 8.0.2\n- [Release notes](https://github.com/actions/download-artifact/releases)\n- [Commits](https://github.com/actions/download-artifact/compare/3e5f45b2cfb9172054b4087a40e8e0b5a5461e7c...9000827ccba6bdab643e8b6fd33ac0654aef8333)\n\n---\nupdated-dependencies:\n- dependency-name: actions/download-artifact\n  dependency-version: 8.0.2\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: actions/upload-artifact\n  dependency-version: 7.0.2\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: github/codeql-action/analyze\n  dependency-version: 4.38.3\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: github/codeql-action/init\n  dependency-version: 4.38.3\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: github/codeql-action/upload-sarif\n  dependency-version: 4.38.3\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-10-11T02:17:18Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/b00d80b9b4faa57a57e58cf81ad4d950c9599f1f"
        },
        "date": 1791699984557,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score",
            "value": 83.85,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang",
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "2e5de53b997288772be33e6b56c3f6aed2edb1c7",
          "message": "fix(scripts): security-alerts updates the open summary issue instead of filing a new one (#478)\n\nGet-TrackedIssues keyed each marker to the LAST issue in the listing. The REST\nissues listing (state=all) is newest first, so with a closed old summary and an\nopen newer one the map kept the CLOSED issue, and every weekly run filed a\nduplicate summary issue. Prefer the OPEN issue for a marker, and between two of\nthe same state the higher number. Port of Chris-Wolfgang/repo-template#719.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-10-14T20:23:30Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/2e5de53b997288772be33e6b56c3f6aed2edb1c7"
        },
        "date": 1792304784649,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score",
            "value": 83.85,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang",
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "71470642d3f7c0a8d59f5cf06b3af29cef539c09",
          "message": "docs(reproducible-build): name the exact SDK from the release manifest (#107) (#544)\n\nThe Tooling section said \"the 10.0 feature band current on the release\ndate\". With the manifest now carrying \"sdk\" and \"buildImage\", it tells a\nverifier to use that exact SDK (pinned with `dotnet new globaljson` or\ninstalled with dotnet-install), keeps the run-log pointer for older\nreleases, and the caveat now asks for the exact SDK rather than the band.\n\nCo-authored-by: Claude Fable 5.1 <noreply@anthropic.com>",
          "timestamp": "2026-11-08T02:51:44Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/71470642d3f7c0a8d59f5cf06b3af29cef539c09"
        },
        "date": 1794142140426,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score",
            "value": 84.54,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang",
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "66c8d7969632c51ae1d400e3490b69c4b7b2ee72",
          "message": "build: pin the .NET SDK to the 10.0 major in global.json (#596)\n\nUbuntu runner image 20261111.196 preinstalls SDK 11.0.100. Without a\nglobal.json the build takes the newest installed SDK, so Linux and Windows\ncan compile with different SDKs (cross-OS reproducible-build mismatch seen on\nEtl-DbClient main 07871c1). Pin the 10.0 major with latestFeature roll-forward,\nas the fleet reproducible-builds standard specifies.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-14T12:52:12Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/66c8d7969632c51ae1d400e3490b69c4b7b2ee72"
        },
        "date": 1794749350249,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score (tests/Wolfgang.Etl.SqlBulkCopy.Tests.Unit)",
            "value": 84.6,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang",
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "284b16aa7b0679de93ca8f7969d255250e499ab7",
          "message": "chore(template): sync eight stale template copies of manual scripts and docs (#642)\n\nEach of these files in this repo was an older, unmodified copy of the\nrepo-template file (its blob appears in the template's history), so this\ntakes the template's current version (repo-template main 5cf307b):\ndocs/DOCFX-VERSION-PICKER.md, docs/STACKED-PRS.md,\nscripts/Fix-BranchRuleset.ps1, scripts/Setup-Labels.ps1,\nscripts/pin-actions.ps1, scripts/restack.ps1,\nscripts/templates/maintenance-parent-body.md, scripts/upgrade.ps1.\nNone of them is called by a workflow or by build-pr.ps1.\n\nRefs #41\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-21T20:52:59Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/284b16aa7b0679de93ca8f7969d255250e499ab7"
        },
        "date": 1795356229751,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score (tests/Wolfgang.Etl.SqlBulkCopy.Tests.Unit)",
            "value": 88.75,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang",
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1fa6c9c2ce516cf6432f22ec5fe81eb690c612ac",
          "message": "test: kill the TypeMap descriptor, NotMapped and element-type survivors (#414) (#663)\n\n* test: kill the CustomAction validation and post-action log survivors (#414)\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n* test: kill the TypeMap descriptor, NotMapped and element-type survivors (#414)\n\nAdds TypeMapMutationHardeningTests3: the descriptor path (table name, nested\nmap, generated accessors), the NotMapped-type column skip, the NotMapped\ncollection property, List<string>, indexers, a non-generic ArrayList and a\ncollection that implements a second generic interface.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-28T19:32:28Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/1fa6c9c2ce516cf6432f22ec5fe81eb690c612ac"
        },
        "date": 1795932976325,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score (tests/Wolfgang.Etl.SqlBulkCopy.Tests.Unit)",
            "value": 92.92,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "e67a2097e647c66bcb6414a134efa2f754a8281a",
          "message": "Bump the dotnet-dependencies group with 1 update (#697)\n\nBumps dotnet-reportgenerator-globaltool from 5.6.2 to 5.6.3\n\n---\nupdated-dependencies:\n- dependency-name: dotnet-reportgenerator-globaltool\n  dependency-version: 5.6.3\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>\nCo-authored-by: Chris Wolfgang <210299580+Chris-Wolfgang@users.noreply.github.com>",
          "timestamp": "2026-12-05T22:20:37Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/e67a2097e647c66bcb6414a134efa2f754a8281a"
        },
        "date": 1796537815152,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score (tests/Wolfgang.Etl.SqlBulkCopy.Tests.Unit)",
            "value": 98.56,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang",
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "ab174a46d49d8cf322be5b1071fc1b00646e5183",
          "message": "test: cover the last Stryker NoCoverage mutants (#414) (#807)\n\nColumnMapNullGuardTests pins the four argument guards of the generated-code\nColumnMap constructor, which generated code never trips. A new\nLoaderWritePathMutationHardeningTests case lowers MaximumItemCount while the\nloader waits for the next item, the only way to reach the loop-top break in\nLoadWorkerAsync.\n\nRefs #414\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-11T02:32:00Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/ab174a46d49d8cf322be5b1071fc1b00646e5183"
        },
        "date": 1796957517053,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score (tests/Wolfgang.Etl.SqlBulkCopy.Tests.Unit)",
            "value": 100,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang",
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "7610695266a5354f4b74a8bc1348cb3e61ec936a",
          "message": "fix(inspectcode): mark polyfill getters [UsedImplicitly] (alerts 1279-1281) (#821)\n\nThe UnconditionalSuppressMessageAttribute polyfill's Category, CheckId and\nJustification getters are read by trim/AOT tooling, never by source here.\nThey carried \"// ReSharper disable once UnusedAutoPropertyAccessor.Global\",\nbut InspectCode did not honour it on every run: main f7d2e84's SARIF reported\nall three with no suppressions, while #820's run on the same commit reported 0.\n\nUse an in-source JetBrains.Annotations.UsedImplicitlyAttribute instead:\ninternal, [Conditional(\"JETBRAINS_ANNOTATIONS\")] so nothing reaches the\ncompiled assembly, and compiled only under the polyfill's own\n#if !NET5_0_OR_GREATER. No package dependency is added.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-12T18:17:49Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/7610695266a5354f4b74a8bc1348cb3e61ec936a"
        },
        "date": 1797142888170,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score (tests/Wolfgang.Etl.SqlBulkCopy.Tests.Unit)",
            "value": 100,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang",
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "3d99115e89877d7ff392d9782c52281a6e10c954",
          "message": "build(semgrep): recompile semgrep.txt with the overrides file (#832)\n\nDependabot's semgrep 1.188.0 -> 1.189.0 bump (#828) regenerated\nsemgrep.txt without --override semgrep-overrides.txt, so mcp fell back\nto 1.29.0 and wcmatch to 8.5.2, reopening the mcp and wcmatch\nDependabot alerts. Recompiled with the command in the file header:\n\n  uv pip compile --universal --generate-hashes semgrep.in -o semgrep.txt --override semgrep-overrides.txt\n\nmcp 1.29.0 -> 1.30.0, wcmatch 8.5.2 -> 13.0.1 (bracex 3.3), semgrep stays 1.189.0.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-19T15:14:11Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/3d99115e89877d7ff392d9782c52281a6e10c954"
        },
        "date": 1797747350809,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score (tests/Wolfgang.Etl.SqlBulkCopy.Tests.Unit)",
            "value": 100,
            "unit": "%"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "fc87d27fd8b0c22501f8f6bd4ec374d1981f0060",
          "message": "Bump the dotnet-dependencies group with 8 updates (#908)\n\nBumps dotnet-counters from 10.0.750501 to 11.0.756701\nBumps dotnet-reportgenerator-globaltool from 5.6.3 to 5.6.4\nBumps dotnet-symbol from 10.0.750501 to 11.0.756701\nBumps jetbrains.resharper.globaltools from 2026.3.1 to 2026.3.2\nBumps Meziantou.Analyzer from 3.0.357 to 3.0.362\nBumps Wolfgang.Etl.Abstractions from 0.29.0 to 0.30.0\nBumps Wolfgang.Etl.TestKit from 0.29.0 to 0.30.0\nBumps Wolfgang.Etl.TestKit.Xunit from 0.29.0 to 0.30.0\n\n---\nupdated-dependencies:\n- dependency-name: dotnet-counters\n  dependency-version: 11.0.756701\n  dependency-type: direct:production\n  update-type: version-update:semver-major\n  dependency-group: dotnet-dependencies\n- dependency-name: dotnet-reportgenerator-globaltool\n  dependency-version: 5.6.4\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: dotnet-symbol\n  dependency-version: 11.0.756701\n  dependency-type: direct:production\n  update-type: version-update:semver-major\n  dependency-group: dotnet-dependencies\n- dependency-name: jetbrains.resharper.globaltools\n  dependency-version: 2026.3.2\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Meziantou.Analyzer\n  dependency-version: 3.0.362\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Wolfgang.Etl.Abstractions\n  dependency-version: 0.30.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Wolfgang.Etl.TestKit\n  dependency-version: 0.30.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Wolfgang.Etl.TestKit.Xunit\n  dependency-version: 0.30.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>\nCo-authored-by: Chris Wolfgang <210299580+Chris-Wolfgang@users.noreply.github.com>",
          "timestamp": "2026-12-24T23:58:18Z",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/fc87d27fd8b0c22501f8f6bd4ec374d1981f0060"
        },
        "date": 1798352245385,
        "tool": "customBiggerIsBetter",
        "benches": [
          {
            "name": "Mutation score (tests/Wolfgang.Etl.SqlBulkCopy.Tests.Unit)",
            "value": 100,
            "unit": "%"
          }
        ]
      }
    ]
  }
}