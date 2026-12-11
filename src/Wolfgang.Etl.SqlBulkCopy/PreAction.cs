namespace Wolfgang.Etl.SqlBulkCopy;

/// <summary>
/// Specifies the action to execute before the bulk copy loading operation begins.
/// </summary>
public enum PreAction
{
    /// <summary>
    /// No pre-load action is executed.
    /// </summary>
    None = 0,

    /// <summary>
    /// Executes <c>DELETE FROM [Schema].[Table]</c> before loading, once for every table the
    /// load writes: the destination table and the table of every nested collection, at any
    /// depth. Child tables are cleared before their parents, so a foreign key from a child
    /// table to its parent does not block the delete. A record type that is not mapped to a
    /// table itself but carries nested collections clears only those collections' tables.
    /// </summary>
    DeleteAllRecords = 1,

    /// <summary>
    /// Executes <c>TRUNCATE TABLE [Schema].[Table]</c> before loading, removing all records and
    /// resetting identity columns, once for every table the load writes: the destination table
    /// and the table of every nested collection, at any depth, children before parents.
    /// </summary>
    /// <remarks>
    /// SQL Server refuses to truncate a table that any foreign key references, even an empty
    /// one. When a child table has a foreign key to its parent, use
    /// <see cref="DeleteAllRecords"/> instead, or <see cref="CustomAction"/> for a tailored
    /// clean-up.
    /// </remarks>
    TruncateTable = 2,

    /// <summary>
    /// Invokes the user-supplied <see cref="SqlBulkCopyLoader{TRecord}.PreLoadCustomAction"/>
    /// delegate before loading.
    /// </summary>
    CustomAction = 3
}
