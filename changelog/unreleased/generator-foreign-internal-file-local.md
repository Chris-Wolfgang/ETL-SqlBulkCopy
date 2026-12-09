type: fix

The `[BulkCopyable]` source generator no longer emits code that fails to compile for a type that inherits `internal` or `protected internal` properties from a base class in another assembly (CS0122), or for a `file`-local type (CS0234). Such properties are left to the reflection path, and a `file`-local type is mapped by reflection.
