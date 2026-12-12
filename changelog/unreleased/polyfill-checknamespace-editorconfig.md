type: internal

The polyfills' namespace exception for InspectCode's CheckNamespace inspection now lives in `src/.editorconfig` (scoped to `Polyfills/`, #823) instead of per-file `// ReSharper disable once` comments, which CI InspectCode did not honour on every run (code-scanning alert 1332), and the `RequiresUnreferencedCodeAttribute` polyfill's tool-read `Message` getter is marked `[UsedImplicitly]`. No change to the compiled package.
