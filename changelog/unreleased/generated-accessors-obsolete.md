type: fix

A `[BulkCopyable]` type may have `[Obsolete]` properties: the generated accessors no longer raise CS0612, CS0618 or a custom obsolete diagnostic in the consumer's build. A type with an `[Obsolete(error: true)]` property, which used to fail with CS0619, is mapped by reflection instead.
