type: internal

The `UnconditionalSuppressMessageAttribute` polyfill (net462 and netstandard2.0 builds) marks its tool-read getters with an in-source `[UsedImplicitly]` instead of a ReSharper comment, which InspectCode did not honour on every run (code-scanning alerts 1279-1281). No change to the compiled package.
