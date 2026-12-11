type: breaking

`PreAction.DeleteAllRecords` and `PreAction.TruncateTable` now clear every table the load writes, the destination table and each nested-collection table (children before parents), instead of the destination table only; they also work on a `[NotMapped]` record type that only carries nested collections.
