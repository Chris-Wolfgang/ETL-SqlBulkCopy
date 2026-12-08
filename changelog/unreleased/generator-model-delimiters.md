type: fix

The `[BulkCopyable]` source generator now emits compilable code for an enum property whose type is nested in a generic type with two or more type arguments, and for `[Column]` / `[Table]` names containing control characters such as a newline (string literals are escaped with Roslyn's `SymbolDisplay.FormatLiteral`). A name containing one of the generator's internal separator characters (U+001C-U+001F) makes the type fall back to the reflection map.
