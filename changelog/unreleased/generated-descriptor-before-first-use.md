type: fix

A `[BulkCopyable]` type in a separate assembly uses its generated map even when nothing in that assembly has run before the load starts. Before, such a type was silently mapped by reflection for the rest of the process.
