type: fix

Loading one record type into many destination tables (for example a staging table per run) no longer grows the mapping cache or compiles the property getters again for each name: the map is cached once per type and `DestinationTableName` / `DestinationSchemaName` are applied to it per load.
