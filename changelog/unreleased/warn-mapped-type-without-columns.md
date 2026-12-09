type: fix

The loader now logs a warning when a mapped type (not `[NotMapped]`) has no column properties, only nested tables, instead of silently bulk-copying its rows with no columns; mark such container types `[NotMapped]`. This becomes an error in the next breaking release.
