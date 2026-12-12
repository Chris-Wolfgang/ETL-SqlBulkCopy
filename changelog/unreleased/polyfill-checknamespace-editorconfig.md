type: internal

The polyfills' namespace exception for InspectCode's CheckNamespace inspection now lives in `src/.editorconfig` (scoped to `Polyfills/`) instead of per-file `// ReSharper disable once` comments, which CI InspectCode did not honour on every run (code-scanning alert 1332). No change to the compiled package.
