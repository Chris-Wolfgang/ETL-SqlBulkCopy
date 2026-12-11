using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Wolfgang.Etl.Abstractions;

namespace Wolfgang.Etl.SqlBulkCopy;

/// <summary>
/// Loads items of type <typeparamref name="TRecord"/> into a SQL Server table
/// using <c>SqlBulkCopy</c> for high-throughput bulk insert operations.
/// </summary>
/// <typeparam name="TRecord">The type of items to load. Must be <c>notnull</c>.</typeparam>
/// <remarks>
/// <para>
/// Maps .NET types to SQL Server tables using <c>System.ComponentModel.DataAnnotations.Schema</c>
/// attributes: <c>[Table]</c>, <c>[Column]</c>, and <c>[NotMapped]</c>.
/// </para>
/// <para>
/// Supports nested collection properties that map to separate child tables,
/// optional pre/post-load actions, and opt-in data validation.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// var loader = new SqlBulkCopyLoader&lt;Person&gt;
/// (
///     connection,
///     new SqlBulkCopyLoaderOptions&lt;Person&gt;
///     {
///         BatchSize = 5000,
///         BulkCopyTimeout = 60
///     }
/// );
/// await loader.LoadAsync(items, cancellationToken);
/// </code>
/// </example>
public sealed class SqlBulkCopyLoader<TRecord> : LoaderBase<TRecord, SqlBulkCopyReport>
    where TRecord : notnull
{
    private static readonly string OperationName = $"SQL bulk copy loading of {typeof(TRecord).Name}";
    private readonly SqlConnection? _connection;
    private readonly SqlTransaction? _transaction;
    private readonly ILogger _logger;
    private readonly IProgressTimer? _progressTimer;
    private readonly ISqlBulkCopyWrapperFactory? _wrapperFactory;
    private readonly ISqlCommandExecutor? _commandExecutor;
    private Action? _progressTimerHandler;
    private int _batchSize = 10_000;

    // Largest capacity a row buffer starts at; it grows toward BatchSize as rows arrive (#607).
    internal const int MaxInitialBufferCapacity = 1024;
    private int _bulkCopyTimeout = 30;
    private int _batchCount;

    // Items accepted into a batch (written or still buffered) in the current load. Drives the
    // MaximumItemCount limit; CurrentItemCount advances only after each batch is written.
    private int _acceptedItemCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlBulkCopyLoader{TRecord}"/> class.
    /// </summary>
    /// <param name="connection">The SQL Server connection.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="connection"/> is <c>null</c>.
    /// </exception>
    public SqlBulkCopyLoader
    (
        SqlConnection connection
    )
        : this(connection, options: null)
    {
    }



    /// <summary>
    /// Initializes a new instance of the <see cref="SqlBulkCopyLoader{TRecord}"/> class
    /// with diagnostic logging.
    /// </summary>
    /// <param name="connection">The SQL Server connection.</param>
    /// <param name="logger">
    /// An optional logger instance for diagnostic output. When <c>null</c> — or omitted —
    /// <see cref="NullLogger.Instance"/> is used and logging is disabled.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="connection"/> is <c>null</c>.
    /// </exception>
    public SqlBulkCopyLoader
    (
        SqlConnection connection,
        ILogger<SqlBulkCopyLoader<TRecord>>? logger = null
    )
        : this(connection, options: null, transaction: null, logger: logger)
    {
    }



    /// <summary>
    /// Initializes a new instance of the <see cref="SqlBulkCopyLoader{TRecord}"/> class
    /// with full configuration.
    /// </summary>
    /// <param name="connection">The SQL Server connection.</param>
    /// <param name="options">The bulk copy options.</param>
    /// <param name="transaction">An optional external transaction.</param>
    /// <param name="logger">An optional logger instance for diagnostic output.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="connection"/> is <c>null</c>.
    /// </exception>
    public SqlBulkCopyLoader
    (
        SqlConnection connection,
        SqlBulkCopyOptions options,
        SqlTransaction? transaction,
        ILogger<SqlBulkCopyLoader<TRecord>>? logger = null
    )
        : this(connection, new SqlBulkCopyLoaderOptions<TRecord> { BulkCopyOptions = options }, transaction, logger)
    {
    }



    /// <summary>
    /// Initializes a new instance of the <see cref="SqlBulkCopyLoader{TRecord}"/> class configured
    /// through an options record (ADR-0009 in Wolfgang.Etl.Abstractions). This is the initialization path every other constructor
    /// chains into.
    /// </summary>
    /// <param name="connection">The open <see cref="SqlConnection"/> to bulk-copy into. The caller owns its lifetime.</param>
    /// <param name="options">
    /// The loader's configuration, including the settings inherited from <see cref="LoaderOptions"/>. When
    /// <see langword="null"/> — or omitted — every documented default applies.
    /// </param>
    /// <param name="transaction">An optional <see cref="SqlTransaction"/> the bulk copy and the pre/post actions run in.</param>
    /// <param name="logger">An optional logger. When <see langword="null"/> — or omitted — <see cref="NullLogger.Instance"/> is used.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> is <see langword="null"/>.</exception>
    /// <remarks>
    /// The option values are not re-validated here: an out-of-range
    /// <see cref="SqlBulkCopyLoaderOptions{TRecord}.BatchSize"/> or
    /// <see cref="SqlBulkCopyLoaderOptions{TRecord}.BulkCopyTimeout"/> already throws
    /// <see cref="ArgumentOutOfRangeException"/> from its <c>init</c> accessor, when the
    /// options object is built.
    /// </remarks>
    /// <example>
    /// <code>
    /// // One transaction spanning every file: either every file lands or none
    /// // do (roll back on any failure).
    /// using var transaction = connection.BeginTransaction();
    /// try
    /// {
    ///     foreach (var file in files)
    ///     {
    ///         var loader = new SqlBulkCopyLoader&lt;Person&gt;
    ///         (
    ///             connection,
    ///             new SqlBulkCopyLoaderOptions&lt;Person&gt; { DestinationTableName = "People" },
    ///             transaction
    ///         );
    ///
    ///         await loader.LoadAsync(file, cancellationToken);
    ///     }
    ///
    ///     transaction.Commit();
    /// }
    /// catch
    /// {
    ///     // Roll back, but don't let a rollback failure mask the original error.
    ///     try
    ///     {
    ///         transaction.Rollback();
    ///     }
    ///     catch
    ///     {
    ///         // Ignore: rethrow the original load exception below.
    ///     }
    ///
    ///     throw;
    /// }
    /// </code>
    /// </example>
    /// <example>
    /// <code>
    /// // Commit after each file: a mid-run failure keeps the files already
    /// // committed (good for large, independent files and restartability).
    /// foreach (var file in files)
    /// {
    ///     using var transaction = connection.BeginTransaction();
    ///     var loader = new SqlBulkCopyLoader&lt;Person&gt;
    ///     (
    ///         connection,
    ///         new SqlBulkCopyLoaderOptions&lt;Person&gt; { DestinationTableName = "People" },
    ///         transaction
    ///     );
    ///
    ///     await loader.LoadAsync(file, cancellationToken);
    ///     transaction.Commit();
    /// }
    /// </code>
    /// </example>
    public SqlBulkCopyLoader
    (
        SqlConnection connection,
        SqlBulkCopyLoaderOptions<TRecord>? options = null,
        SqlTransaction? transaction = null,
        ILogger<SqlBulkCopyLoader<TRecord>>? logger = null
    )
        : base(options)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _transaction = transaction;
        _logger = logger ?? (ILogger)NullLogger.Instance;
        _wrapperFactory = new SqlBulkCopyWrapperFactory(connection, options?.BulkCopyOptions ?? SqlBulkCopyOptions.Default, transaction);
        _commandExecutor = new SqlConnectionCommandExecutor(connection, transaction);
        ApplyOptions(options);
    }



    /// <summary>
    /// Initializes a new instance of the <see cref="SqlBulkCopyLoader{TRecord}"/> class
    /// with an injected wrapper factory and progress timer for testing.
    /// </summary>
    /// <param name="wrapperFactory">The factory for creating bulk copy wrappers.</param>
    /// <param name="timer">An optional progress timer to inject. When <c>null</c>, the
    /// base class creates a <c>SystemProgressTimer</c>.</param>
    /// <param name="commandExecutor">
    /// Optional SQL command executor for pre/post actions. When <c>null</c>, a
    /// SQL-issuing pre-action (<see cref="PreAction.DeleteAllRecords"/> or
    /// <see cref="PreAction.TruncateTable"/>) throws
    /// <see cref="InvalidOperationException"/>. Tests that exercise those must
    /// supply a fake.
    /// <para>
    /// <see cref="PostAction"/> has no SQL-issuing member — only
    /// <see cref="PostAction.None"/> and <see cref="PostAction.CustomAction"/> —
    /// so no post-action reaches this executor. A <c>CustomAction</c> on either
    /// side needs a real <c>SqlConnection</c> instead, and throws from the
    /// connection check rather than from here.
    /// </para>
    /// </param>
    /// <param name="logger">An optional logger instance.</param>
    /// <param name="options">The loader's configuration, applied after construction the same way the public options constructor applies it; <see langword="null"/> keeps the defaults.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="wrapperFactory"/> is <see langword="null"/>.
    /// </exception>
    internal SqlBulkCopyLoader
    (
        ISqlBulkCopyWrapperFactory wrapperFactory,
        IProgressTimer? timer,
        ISqlCommandExecutor? commandExecutor = null,
        ILogger? logger = null,
        SqlBulkCopyLoaderOptions<TRecord>? options = null
    )
        : base(options)
    {
        _wrapperFactory = wrapperFactory ?? throw new ArgumentNullException(nameof(wrapperFactory));
        _logger = logger ?? NullLogger.Instance;
        _progressTimer = timer;
        _commandExecutor = commandExecutor;
        ApplyOptions(options);
    }



    /// <summary>
    /// Gets the factory that creates the <c>SqlBulkCopy</c> wrapper for each batch.
    /// Exposed to the unit tests so they can check which <c>SqlBulkCopyOptions</c> a
    /// public constructor handed to it without a live server.
    /// </summary>
    internal ISqlBulkCopyWrapperFactory? WrapperFactory => _wrapperFactory;



    /// <summary>
    /// Gets or sets the number of rows in each batch sent to the server.
    /// </summary>
    /// <value>The default is 10,000.</value>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when the value is less than 1.
    /// </exception>
    public int BatchSize
    {
        get => _batchSize;
        [Obsolete("Configure BatchSize through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")]
        set
        {
            if (value < 1)
            {
                throw new ArgumentOutOfRangeException
                (
                    nameof(value),
                    value,
                    "BatchSize must be at least 1."
                );
            }

            _batchSize = value;
        }
    }



    /// <summary>
    /// Gets or sets the timeout in seconds for each bulk copy operation.
    /// A value of 0 means no timeout.
    /// </summary>
    /// <value>The default is 30 seconds.</value>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when the value is negative.
    /// </exception>
    public int BulkCopyTimeout
    {
        get => _bulkCopyTimeout;
        [Obsolete("Configure BulkCopyTimeout through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")]
        set
        {
            if (value < 0)
            {
                throw new ArgumentOutOfRangeException
                (
                    nameof(value),
                    value,
                    "BulkCopyTimeout must be 0 or greater."
                );
            }

            _bulkCopyTimeout = value;
        }
    }



    private string? _destinationTableName;

    /// <summary>
    /// Gets or sets an optional destination table name override.
    /// When <c>null</c>, the table name is derived from the <c>[Table]</c> attribute
    /// or the type name. The value is a single identifier and is bracket-escaped as such:
    /// <c>"dbo.People"</c> targets a table literally named <c>[dbo.People]</c>. Put the schema in
    /// <see cref="DestinationSchemaName"/>.
    /// </summary>
    public string? DestinationTableName { get => _destinationTableName; [Obsolete("Configure DestinationTableName through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _destinationTableName = value; }



    private string? _destinationSchemaName;

    /// <summary>
    /// Gets or sets an optional destination schema name override.
    /// When <c>null</c>, the schema is derived from the <c>[Table]</c> attribute.
    /// </summary>
    public string? DestinationSchemaName { get => _destinationSchemaName; [Obsolete("Configure DestinationSchemaName through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _destinationSchemaName = value; }



    private bool _enableDataValidation;

    /// <summary>
    /// Gets or sets a value indicating whether to validate each item using
    /// <see cref="System.ComponentModel.DataAnnotations"/> attributes before loading.
    /// </summary>
    /// <value>The default is <c>false</c>.</value>
    /// <remarks>
    /// <para>
    /// Enabling validation adds per-item overhead. Validation is applied recursively
    /// to root <typeparamref name="TRecord"/> instances and to every level of
    /// nested-collection children. Under <see cref="ValidationFailureBehavior.Throw"/> a root
    /// item and all of its nested children are validated before the item enters its batch, so a
    /// failure is raised before any row of that batch is written (earlier batches are already
    /// sent; use an external transaction to make the load all-or-nothing). This enumerates each
    /// nested collection once more, so it must be re-enumerable. Under
    /// <see cref="ValidationFailureBehavior.Skip"/> nested children are validated while their
    /// parent batch is being written, so a skipped child never prevents its parent from loading. How a failure is handled is controlled by
    /// <see cref="ValidationFailureBehavior"/> — the default is to throw a
    /// <see cref="SqlBulkCopyValidationException"/>, which fails loudly and
    /// stops the load. Set <see cref="ValidationFailureBehavior"/> to
    /// <see cref="Wolfgang.Etl.SqlBulkCopy.ValidationFailureBehavior.Skip"/>
    /// to tolerate dirty data and drop only the failing items.
    /// </para>
    /// <para>
    /// Validation uses the reflection-based
    /// <see cref="System.ComponentModel.DataAnnotations.Validator"/>. A trimmed or
    /// Native-AOT application that enables it must preserve the public properties
    /// of <typeparamref name="TRecord"/> (and of nested child types) together with
    /// their validation attributes, or the trimmer may remove what the validator reads.
    /// </para>
    /// </remarks>
    public bool EnableDataValidation { get => _enableDataValidation; [Obsolete("Configure EnableDataValidation through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _enableDataValidation = value; }



    private bool _isDryRun;

    /// <summary>
    /// Gets or sets a value indicating whether the load runs as a dry run —
    /// validating the pipeline against real data without writing to SQL Server.
    /// </summary>
    /// <value>The default is <c>false</c>.</value>
    /// <remarks>
    /// When <c>true</c>, the loader still enumerates the source, applies
    /// <c>SkipItemCount</c> / <c>MaximumItemCount</c>, runs data
    /// validation, increments the progress counters, and logs as usual — but
    /// performs <b>no</b> SQL side effects: the <see cref="PreAction"/> /
    /// <see cref="PostAction"/> (e.g. truncate / delete) and the bulk insert are
    /// all skipped. This lets a caller confirm a pipeline runs end-to-end and
    /// surfaces mapping / validation errors without touching the destination.
    /// </remarks>
    public bool IsDryRun { get => _isDryRun; [Obsolete("Configure IsDryRun through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _isDryRun = value; }



    private ValidationFailureBehavior _validationFailureBehavior = ValidationFailureBehavior.Throw;

    /// <summary>
    /// Gets or sets how the loader reacts to a validation failure when
    /// <see cref="EnableDataValidation"/> is <c>true</c>.
    /// </summary>
    /// <value>
    /// The default is
    /// <see cref="Wolfgang.Etl.SqlBulkCopy.ValidationFailureBehavior.Throw"/>.
    /// </value>
    /// <remarks>
    /// See <see cref="Wolfgang.Etl.SqlBulkCopy.ValidationFailureBehavior"/>
    /// for the semantics of each option. The same setting applies to both
    /// root <typeparamref name="TRecord"/> instances and nested-collection
    /// children.
    /// </remarks>
    public ValidationFailureBehavior ValidationFailureBehavior { get => _validationFailureBehavior; [Obsolete("Configure ValidationFailureBehavior through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _validationFailureBehavior = value; }



    private Action<TRecord, ICollection<ValidationResult>>? _onValidationFailed;

    /// <summary>
    /// Gets or sets an optional callback invoked when a root
    /// <typeparamref name="TRecord"/> fails validation.
    /// </summary>
    /// <remarks>
    /// Only invoked when <see cref="EnableDataValidation"/> is <c>true</c>.
    /// The callback runs <em>before</em> the configured
    /// <see cref="ValidationFailureBehavior"/> takes effect, so consumers
    /// can log / inspect the failing item from a single hook regardless of
    /// whether the loader then throws or skips. The callback receives the
    /// failing root item and the collection of validation errors. For
    /// nested-collection children, see <see cref="OnNestedValidationFailed"/>.
    /// </remarks>
    public Action<TRecord, ICollection<ValidationResult>>? OnValidationFailed { get => _onValidationFailed; [Obsolete("Configure OnValidationFailed through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _onValidationFailed = value; }



    private Action<object, ICollection<ValidationResult>>? _onNestedValidationFailed;

    /// <summary>
    /// Gets or sets an optional callback invoked when a nested-collection
    /// child instance fails validation.
    /// </summary>
    /// <remarks>
    /// Only invoked when <see cref="EnableDataValidation"/> is <c>true</c>.
    /// The callback runs <em>before</em> the configured
    /// <see cref="ValidationFailureBehavior"/> takes effect. The child is
    /// passed as <see cref="object"/> because the child type is resolved at
    /// load time, not at <typeparamref name="TRecord"/> definition. For
    /// root-item validation, see <see cref="OnValidationFailed"/>.
    /// </remarks>
    public Action<object, ICollection<ValidationResult>>? OnNestedValidationFailed { get => _onNestedValidationFailed; [Obsolete("Configure OnNestedValidationFailed through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _onNestedValidationFailed = value; }



    private PreAction _preAction;

    /// <summary>
    /// Gets or sets the action to execute before loading begins.
    /// </summary>
    /// <value>The default is <see cref="Wolfgang.Etl.SqlBulkCopy.PreAction.None"/>.</value>
    public PreAction PreAction { get => _preAction; [Obsolete("Configure PreAction through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _preAction = value; }



    private Func<PreLoadActionParameters, Task>? _preLoadCustomAction;

    /// <summary>
    /// Gets or sets the custom delegate to invoke when
    /// <see cref="PreAction"/> is <see cref="Wolfgang.Etl.SqlBulkCopy.PreAction.CustomAction"/>.
    /// </summary>
    public Func<PreLoadActionParameters, Task>? PreLoadCustomAction { get => _preLoadCustomAction; [Obsolete("Configure PreLoadCustomAction through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _preLoadCustomAction = value; }



    private PostAction _postAction;

    /// <summary>
    /// Gets or sets the action to execute after loading completes.
    /// </summary>
    /// <value>The default is <see cref="Wolfgang.Etl.SqlBulkCopy.PostAction.None"/>.</value>
    public PostAction PostAction { get => _postAction; [Obsolete("Configure PostAction through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _postAction = value; }



    private Func<PostLoadActionParameters, Task>? _postLoadCustomAction;

    /// <summary>
    /// Gets or sets the custom delegate to invoke when
    /// <see cref="PostAction"/> is <see cref="Wolfgang.Etl.SqlBulkCopy.PostAction.CustomAction"/>.
    /// </summary>
    public Func<PostLoadActionParameters, Task>? PostLoadCustomAction { get => _postLoadCustomAction; [Obsolete("Configure PostLoadCustomAction through SqlBulkCopyLoaderOptions<TRecord> passed to the constructor instead. The setter will be removed in a later release.")] set => _postLoadCustomAction = value; }



    /// <inheritdoc />
    protected override async Task LoadWorkerAsync
    (
        IAsyncEnumerable<TRecord> items,
        CancellationToken token
    )
    {
        // Pre-cancelled token: throw before any pre-action SQL or any pull from the
        // source. WithCancellation only offers the token to GetAsyncEnumerator, so the
        // loop below would otherwise still drain one record. (LoaderBase contract, #267.)
        token.ThrowIfCancellationRequested();

        SqlBulkCopyLogMessages.StartingOperation(_logger, OperationName, exception: null);

        var typeMap = CreateValidatedTypeMap();

        // Dry run: skip all SQL side effects (pre-action, bulk insert, post-action)
        // but still enumerate, validate, count, and report below.
        if (!IsDryRun)
        {
            await ExecutePreActionAsync(typeMap, token).ConfigureAwait(false);
        }

        Volatile.Write(ref _batchCount, 0); // paired with Volatile.Read in CreateProgressReport
        _acceptedItemCount = 0;
        var skipCounter = 0;
        var batch = new List<TRecord>(InitialBufferCapacity(_batchSize));
        var factory = _wrapperFactory!; // every constructor sets this

        await foreach (var item in items.WithCancellation(token).ConfigureAwait(false))
        {
            token.ThrowIfCancellationRequested();

            if (TrySkipItem(ref skipCounter))
            {
                continue;
            }

            if (HasReachedMaximumItemCount())
            {
                break;
            }

            ThrowIfNullItem(item);

            if (EnableDataValidation && !ValidateItemGraph(item, typeMap))
            {
                continue;
            }

            AddToBuffer(batch, item, _batchSize);
            _acceptedItemCount++;

            if (batch.Count >= _batchSize)
            {
                await WriteAndCountBatchAsync(batch, typeMap, factory, token).ConfigureAwait(false);
            }

            // Stop at the limit instead of pulling one more item to discard (#602).
            if (HasReachedMaximumItemCount())
            {
                break;
            }
        }

        await FinalizeLoadAsync(batch, typeMap, factory, token).ConfigureAwait(false);
    }



    private bool TrySkipItem(ref int skipCounter)
    {
        if (skipCounter >= SkipItemCount)
        {
            return false;
        }

        skipCounter++;
        IncrementCurrentSkippedItemCount();
        SqlBulkCopyLogMessages.SkippedItem(_logger, skipCounter, SkipItemCount, exception: null);
        return true;
    }



    /// <summary>
    /// Writes <paramref name="batch"/>, then counts its items and clears it. Counting only after the
    /// write succeeds keeps <c>CurrentItemCount</c> equal to the rows actually sent, so a caller that
    /// resumes with <c>SkipItemCount</c> after a failed batch does not skip rows that were never written.
    /// </summary>
    private async Task WriteAndCountBatchAsync
    (
        List<TRecord> batch,
        TypeMap typeMap,
        ISqlBulkCopyWrapperFactory factory,
        CancellationToken token
    )
    {
        await WriteBatchAsync(batch, typeMap, factory, token).ConfigureAwait(false);
        IncrementCurrentItemCount(batch.Count);
        batch.Clear();
    }



    private bool HasReachedMaximumItemCount()
    {
        // Compares the accepted (buffered) count, not CurrentItemCount, which only advances after a write.
        if (_acceptedItemCount < MaximumItemCount)
        {
            return false;
        }

        SqlBulkCopyLogMessages.ReachedMaximumItemCount(_logger, MaximumItemCount, exception: null);
        return true;
    }



    /// <summary>
    /// Validates a root item and, under <see cref="ValidationFailureBehavior.Throw"/>, every
    /// nested child beneath it, so a failure is raised before any row of the item's batch is
    /// written. Under <see cref="ValidationFailureBehavior.Skip"/> children are filtered when
    /// they are written instead, because a skipped child must not be sent while its parent is.
    /// </summary>
    private bool ValidateItemGraph(TRecord item, TypeMap typeMap)
    {
        if (!ValidateItem(item))
        {
            return false;
        }

        if (ValidationFailureBehavior == ValidationFailureBehavior.Throw)
        {
            ValidateNestedGraph(item, typeMap);
        }

        return true;
    }



    private void ValidateNestedGraph(object parent, TypeMap typeMap)
    {
        foreach (var nestedMap in typeMap.NestedTables)
        {
            foreach (var child in nestedMap.GetValues(parent))
            {
                ThrowIfNullChild(child, nestedMap);
                ValidateNestedItem(child, nestedMap.ChildTypeMap);
                ValidateNestedGraph(child, nestedMap.ChildTypeMap);
            }
        }
    }



    private static void ThrowIfNullItem(TRecord? item)
    {
        if (item is null)
        {
            throw new InvalidOperationException
            (
                $"The source produced a null item of type '{typeof(TRecord).Name}'. Null items cannot be loaded."
            );
        }
    }



    private static void ThrowIfNullChild(object? child, NestedTableMap nestedMap)
    {
        if (child is null)
        {
            throw new InvalidOperationException
            (
                $"The nested collection property '{nestedMap.PropertyName}' contains a null element. "
                + "Null elements cannot be loaded."
            );
        }
    }



    private async Task FinalizeLoadAsync
    (
        List<TRecord> batch,
        TypeMap typeMap,
        ISqlBulkCopyWrapperFactory factory,
        CancellationToken token
    )
    {
        // Stryker disable once Equality : writing an empty batch creates no wrapper and adds 0 to the count (#414)
        if (batch.Count > 0)
        {
            await WriteAndCountBatchAsync(batch, typeMap, factory, token).ConfigureAwait(false);
        }

        if (!IsDryRun)
        {
            await ExecutePostActionAsync(typeMap, token).ConfigureAwait(false);
        }

        SqlBulkCopyLogMessages.BulkCopyCompleted(_logger, CurrentItemCount, CurrentSkippedItemCount, exception: null);
    }



    /// <inheritdoc />
    protected override SqlBulkCopyReport CreateProgressReport() =>
        new
        (
            CurrentItemCount,
            CurrentSkippedItemCount,
            // CreateProgressReport runs on the progress-timer thread, so read
            // _batchCount with Volatile.Read to reliably observe the latest
            // value written by Interlocked.Increment on the loader thread.
            Volatile.Read(ref _batchCount)
        );



    /// <summary>
    /// Builds the <see cref="TypeMap"/> for <typeparamref name="TRecord"/> against the configured
    /// destination and validates the pre/post action configuration against it.
    /// </summary>
    /// <returns>The validated <see cref="TypeMap"/> for this load.</returns>
    private TypeMap CreateValidatedTypeMap()
    {
        var typeMap = TypeMap.Create
        (
            typeof(TRecord),
            DestinationSchemaName,
            DestinationTableName
        );

        ValidateActionConfiguration(typeMap);
        LogSkippedProperties(typeMap, new HashSet<Type>());

        return typeMap;
    }



    /// <summary>
    /// Logs one warning per record type in the map graph (root and nested children) that
    /// has properties skipped because their type is not supported (#601), and one per
    /// type that maps to a table but has no columns, only nested tables (#735). Each type
    /// is reported once per load even when it appears under several nested properties.
    /// </summary>
    private void LogSkippedProperties(TypeMap typeMap, HashSet<Type> reported)
    {
        if (!reported.Add(typeMap.RecordType))
        {
            return;
        }

        if (typeMap.SkippedPropertyNames.Count > 0)
        {
            SqlBulkCopyLogMessages.UnsupportedPropertiesSkipped
            (
                _logger,
                typeMap.RecordType.Name,
                string.Join(", ", typeMap.SkippedPropertyNames),
                exception: null
            );
        }

        if (typeMap.IsMappedToTable && typeMap.Columns.Count == 0)
        {
            SqlBulkCopyLogMessages.MappedTypeHasNoColumns
            (
                _logger,
                typeMap.RecordType.Name,
                typeMap.TableName,
                exception: null
            );
        }

        foreach (var nested in typeMap.NestedTables)
        {
            LogSkippedProperties(nested.ChildTypeMap, reported);
        }
    }



    /// <inheritdoc />
    protected override IProgressTimer CreateProgressTimer(IProgress<SqlBulkCopyReport> progress)
    {
        if (_progressTimer is not null)
        {
            // Detach the handler from the prior LoadAsync call (if any) before
            // wiring the new IProgress instance, so reuse of a single loader
            // across multiple LoadAsync calls routes progress to the current
            // caller — not the first one — and the previous IProgress is no
            // longer invoked after its LoadAsync has returned.
            if (_progressTimerHandler is not null)
            {
                _progressTimer.Elapsed -= _progressTimerHandler;
            }

            Action handler = () => progress.Report(CreateProgressReport());
            _progressTimer.Elapsed += handler;
            _progressTimerHandler = handler;

            return _progressTimer;
        }

        return base.CreateProgressTimer(progress);
    }



    private Task WriteBatchAsync
    (
        List<TRecord> batch,
        TypeMap typeMap,
        ISqlBulkCopyWrapperFactory factory,
        CancellationToken token
    )
    {
        // Use covariance to avoid an extra full-batch copy for reference TRecord types.
        // For value types, fall back to materializing as object[].
        // Stryker disable once Conditional : forcing the copy for reference types only adds an
        // allocation with the same contents; the forced-false mutant is killed by a value-type test (#414)
        IReadOnlyList<object> rootItems = typeof(TRecord).IsValueType
            ? BoxBatch(batch)
            : (IReadOnlyList<object>)batch;

        return WriteRecursiveAsync(rootItems, typeMap, factory, isRoot: true, token);
    }



    // Boxes a value-type batch into an exact-size array; Cast<object>().ToArray() grows a
    // buffer by doubling because the size of the cast sequence is not known up front.
    private static object[] BoxBatch(List<TRecord> batch)
    {
        var boxed = new object[batch.Count];
        for (var i = 0; i < boxed.Length; i++)
        {
            boxed[i] = batch[i];
        }

        return boxed;
    }



    /// <summary>
    /// The capacity a row buffer starts at: <paramref name="batchSize"/>, but no more than
    /// <see cref="MaxInitialBufferCapacity"/>, so a small load with a very large BatchSize does
    /// not allocate a BatchSize-sized array (8 MB for 1,000,000) before the first row (#607).
    /// </summary>
    internal static int InitialBufferCapacity(int batchSize) => Math.Min(batchSize, MaxInitialBufferCapacity);



    /// <summary>
    /// Adds <paramref name="item"/>, growing <paramref name="buffer"/> by doubling but never past
    /// <paramref name="batchSize"/>. A buffer is flushed at BatchSize, so List's own doubling would
    /// overshoot it (10,000 rows would grow the array to 16,384 slots, onto the large object heap).
    /// </summary>
    internal static void AddToBuffer<T>(List<T> buffer, T item, int batchSize)
    {
        if (buffer.Count == buffer.Capacity)
        {
            // Double, capped at batchSize, but never shrink: a BatchSize lowered mid-load can leave
            // the buffer above it, and assigning the current capacity is a no-op. long: doubling a
            // capacity above int.MaxValue / 2 would overflow.
            buffer.Capacity = (int)Math.Max(buffer.Capacity, Math.Min(buffer.Capacity * 2L, batchSize));
        }

        buffer.Add(item);
    }



    private async Task WriteRecursiveAsync
    (
        IReadOnlyList<object> items,
        TypeMap typeMap,
        ISqlBulkCopyWrapperFactory factory,
        bool isRoot,
        CancellationToken token
    )
    {
        if (typeMap.IsMappedToTable)
        {
            // Enforce BatchSize for both the root batch and any nested table writes.
            for (var offset = 0; offset < items.Count; offset += _batchSize)
            {
                var chunkSize = Math.Min(_batchSize, items.Count - offset);
                var chunk = SliceList(items, offset, chunkSize);

                await WriteToTableAsync(chunk, typeMap, factory, token).ConfigureAwait(false);
                // Interlocked: CreateProgressReport() may read _batchCount from the
                // progress-timer thread.
                var batchCount = Interlocked.Increment(ref _batchCount);

                if (isRoot)
                {
                    SqlBulkCopyLogMessages.BatchWritten(_logger, batchCount, chunk.Count, exception: null);
                }
                else
                {
                    SqlBulkCopyLogMessages.NestedTableBatchWritten
                    (
                        _logger,
                        typeMap.QualifiedTableName,
                        chunk.Count,
                        exception: null
                    );
                }
            }
        }

        // Recurse so grandchildren and deeper nested collections are also written.
        foreach (var nestedMap in typeMap.NestedTables)
        {
            await WriteNestedTableStreamingAsync(items, nestedMap, factory, token)
                .ConfigureAwait(false);
        }
    }



    /// <summary>
    /// Streams a nested collection into <see cref="WriteRecursiveAsync"/> in
    /// fixed-size chunks. We do this even when the parent type is not mapped,
    /// since a [NotMapped] type can still expose collections of mapped children.
    /// </summary>
    /// <remarks>
    /// Bounded by BatchSize per nesting level. The naive
    /// <c>items.SelectMany(GetValues).ToList()</c> would allocate every child
    /// of every parent up front — a 10,000-parent batch with 100 children
    /// each would pin 1,000,000 object references before any write fires.
    /// </remarks>
    private async Task WriteNestedTableStreamingAsync
    (
        IReadOnlyList<object> parents,
        NestedTableMap nestedMap,
        ISqlBulkCopyWrapperFactory factory,
        CancellationToken token
    )
    {
        // Created at the first child, so a parent batch with no children allocates nothing,
        // and cleared after each flush rather than replaced (#607). WriteRecursiveAsync has
        // finished with the rows when it returns: the reader over them is disposed in
        // WriteToTableAsync and the nested recursion below it has completed.
        List<object>? buffer = null;

        foreach (var parent in parents)
        {
            // Observe cancellation at the parent boundary so callers don't have
            // to wait for buffer to fill before a canceled token takes effect
            // when traversing deep or wide nested collections.
            token.ThrowIfCancellationRequested();

            foreach (var child in nestedMap.GetValues(parent))
            {
                token.ThrowIfCancellationRequested();

                ThrowIfNullChild(child, nestedMap);

                // Under Throw the whole graph was already validated when the root item was
                // accepted (ValidateItemGraph); only Skip filters children at write time.
                if (EnableDataValidation
                    && ValidationFailureBehavior == ValidationFailureBehavior.Skip
                    && !ValidateNestedItem(child, nestedMap.ChildTypeMap))
                {
                    // Drop the failing child without breaking the streaming
                    // batch boundary — buffer fill rate is unaffected by
                    // skipped children, so cancellation/timeout semantics
                    // remain consistent with the un-validated path.
                    continue;
                }

                buffer ??= new List<object>(InitialBufferCapacity(_batchSize));
                AddToBuffer(buffer, child, _batchSize);

                if (buffer.Count >= _batchSize)
                {
                    await WriteRecursiveAsync(buffer, nestedMap.ChildTypeMap, factory, isRoot: false, token)
                        .ConfigureAwait(false);
                    buffer.Clear();
                }
            }
        }

        // Stryker disable once Equality : writing an empty buffer creates no wrapper and writes nothing (#414)
        if (buffer is { Count: > 0 })
        {
            await WriteRecursiveAsync(buffer, nestedMap.ChildTypeMap, factory, isRoot: false, token)
                .ConfigureAwait(false);
        }
    }



    internal static IReadOnlyList<object> SliceList(IReadOnlyList<object> source, int offset, int count)
    {
        if (offset == 0 && count == source.Count)
        {
            return source;
        }

        var slice = new object[count];
        for (var i = 0; i < count; i++)
        {
            slice[i] = source[offset + i];
        }
        return slice;
    }



    private async Task WriteToTableAsync
    (
        IReadOnlyList<object> items,
        TypeMap typeMap,
        ISqlBulkCopyWrapperFactory factory,
        CancellationToken token
    )
    {
        using var wrapper = factory.Create();

        wrapper.DestinationTableName = typeMap.QualifiedTableName;
        // Chunking to the user-configured _batchSize is already done upstream in
        // WriteRecursiveAsync, so each call here writes exactly one chunk. Setting
        // SqlBulkCopy.BatchSize to items.Count tells the underlying SqlBulkCopy
        // to send the whole chunk in a single batch (no further sub-batching).
        wrapper.BatchSize = items.Count;
        wrapper.BulkCopyTimeout = _bulkCopyTimeout;

#pragma warning disable S3267 // Side-effecting loop is clearer than LINQ for void methods
        foreach (var column in typeMap.Columns)
        {
            wrapper.AddColumnMapping(column.ColumnName, column.ColumnName);
        }
#pragma warning restore S3267

        using var reader = new TypeMapReader(items, typeMap);
        if (IsDryRun)
        {
            // Dry run: don't write, but still pull the reader so the per-row
            // getter + enum-conversion (mapping) path runs and any mapping /
            // value-extraction error surfaces — just without touching the server.
            await DrainReaderAsync(reader, token).ConfigureAwait(false);
        }
        else
        {
            await wrapper.WriteToServerAsync(reader, token).ConfigureAwait(false);
        }
    }



    private static async Task DrainReaderAsync(TypeMapReader reader, CancellationToken token)
    {
        while (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            for (var i = 0; i < reader.FieldCount; i++)
            {
                _ = reader.GetValue(i);
            }
        }
    }



    /// <summary>
    /// Validates a root <typeparamref name="TRecord"/>. Returns <c>true</c>
    /// if the item passed (continue processing) or <c>false</c> if the item
    /// failed and the loader is configured to skip
    /// (<see cref="ValidationFailureBehavior.Skip"/>).
    /// </summary>
    /// <exception cref="SqlBulkCopyValidationException">
    /// Thrown when the item fails validation and
    /// <see cref="ValidationFailureBehavior"/> is
    /// <see cref="Wolfgang.Etl.SqlBulkCopy.ValidationFailureBehavior.Throw"/>
    /// (the default).
    /// </exception>
    [UnconditionalSuppressMessage
    (
        "Trimming",
        "IL2026:RequiresUnreferencedCode",
        Justification = "Data validation is opt-in (EnableDataValidation, off by default) and is " +
                        "documented as reflection-based: a trimmed or Native-AOT app that enables " +
                        "it must preserve the record type's public properties and their " +
                        "validation attributes. The default path never reaches this method."
    )]
    private bool ValidateItem(TRecord item)
    {
        var context = new ValidationContext(item);
        var results = new List<ValidationResult>();

        if (Validator.TryValidateObject(item, context, results, validateAllProperties: true))
        {
            return true;
        }

        var position = (_acceptedItemCount + CurrentSkippedItemCount).ToString(System.Globalization.CultureInfo.InvariantCulture);
        SqlBulkCopyLogMessages.ValidationFailed(_logger, position, results.Count, exception: null);

        // Run the consumer's hook before deciding throw vs. skip so a single
        // callback works for both modes.
        OnValidationFailed?.Invoke(item, results);

        if (ValidationFailureBehavior == ValidationFailureBehavior.Throw)
        {
            throw new SqlBulkCopyValidationException(item, results);
        }

        IncrementCurrentSkippedItemCount();
        return false;
    }



    /// <summary>
    /// Validates a nested-collection child instance. Mirrors <see cref="ValidateItem"/>
    /// but routes failures to <see cref="OnNestedValidationFailed"/>, logs a
    /// nested-specific message that carries the child table name (so the
    /// log line identifies which nested table a failing child belonged to),
    /// honors <see cref="ValidationFailureBehavior"/> the same way as root
    /// validation, and (when skipping) does not touch
    /// <see cref="LoaderBase{TDestination, TProgress}.CurrentSkippedItemCount"/>
    /// — the source-level skip counter only reflects root items.
    /// </summary>
    /// <exception cref="SqlBulkCopyValidationException">
    /// Thrown when the child fails validation and
    /// <see cref="ValidationFailureBehavior"/> is
    /// <see cref="Wolfgang.Etl.SqlBulkCopy.ValidationFailureBehavior.Throw"/>
    /// (the default).
    /// </exception>
    [UnconditionalSuppressMessage
    (
        "Trimming",
        "IL2026:RequiresUnreferencedCode",
        Justification = "Data validation is opt-in (EnableDataValidation, off by default) and is " +
                        "documented as reflection-based: a trimmed or Native-AOT app that enables " +
                        "it must preserve the record type's public properties and their " +
                        "validation attributes. The default path never reaches this method."
    )]
    private bool ValidateNestedItem(object item, TypeMap childTypeMap)
    {
        var context = new ValidationContext(item);
        var results = new List<ValidationResult>();

        if (Validator.TryValidateObject(item, context, results, validateAllProperties: true))
        {
            return true;
        }

        SqlBulkCopyLogMessages.NestedValidationFailed
        (
            _logger,
            childTypeMap.QualifiedTableName,
            results.Count,
            exception: null
        );

        OnNestedValidationFailed?.Invoke(item, results);

        if (ValidationFailureBehavior == ValidationFailureBehavior.Throw)
        {
            throw new SqlBulkCopyValidationException(item, results);
        }

        return false;
    }



    private void ValidateActionConfiguration(TypeMap typeMap)
    {
        ValidatePreActionConfiguration(typeMap);
        ValidatePostActionConfiguration();
    }



    private void ValidatePreActionConfiguration(TypeMap typeMap)
    {
        switch (PreAction)
        {
            case PreAction.None:
                break;

            case PreAction.CustomAction:
                if (PreLoadCustomAction is null)
                {
                    throw new InvalidOperationException
                    (
                        "PreAction is CustomAction but PreLoadCustomAction is null."
                    );
                }
                break;

            case PreAction.DeleteAllRecords:
            case PreAction.TruncateTable:
                if (CollectPreActionTables(typeMap).Count == 0)
                {
                    throw new InvalidOperationException
                    (
                        $"PreAction is {PreAction} but neither the type nor any nested collection is mapped to a table."
                    );
                }
                break;

            default:
#pragma warning disable S3928, MA0015 // PreAction is a property, not a parameter
                throw new ArgumentOutOfRangeException
                (
                    nameof(PreAction),
                    PreAction,
                    "Unknown PreAction value."
                );
#pragma warning restore S3928, MA0015
        }
    }



    private void ValidatePostActionConfiguration()
    {
        switch (PostAction)
        {
            case PostAction.None:
                break;

            case PostAction.CustomAction:
                if (PostLoadCustomAction is null)
                {
                    throw new InvalidOperationException
                    (
                        "PostAction is CustomAction but PostLoadCustomAction is null."
                    );
                }
                break;

            default:
#pragma warning disable S3928, MA0015 // PostAction is a property, not a parameter
                throw new ArgumentOutOfRangeException
                (
                    nameof(PostAction),
                    PostAction,
                    "Unknown PostAction value."
                );
#pragma warning restore S3928, MA0015
        }
    }



    /// <summary>
    /// Lists every table a load of <paramref name="typeMap"/> writes — the root table, if it is
    /// mapped, and every nested-collection table at any depth — for the built-in pre-actions.
    /// Children come before their parents, so a <c>DELETE</c> never removes a parent row while a
    /// child row still references it. A table reached through more than one collection is listed
    /// once, at its first (deepest-first) position, which still precedes every parent of it.
    /// </summary>
    private static List<string> CollectPreActionTables(TypeMap typeMap)
    {
        var tables = new List<string>();
        AddPreActionTables(typeMap, tables, new HashSet<string>(StringComparer.Ordinal));
        return tables;
    }



    private static void AddPreActionTables(TypeMap typeMap, List<string> tables, HashSet<string> seen)
    {
        foreach (var nestedMap in typeMap.NestedTables)
        {
            AddPreActionTables(nestedMap.ChildTypeMap, tables, seen);
        }

        if (typeMap.IsMappedToTable && seen.Add(typeMap.QualifiedTableName))
        {
            tables.Add(typeMap.QualifiedTableName);
        }
    }



    private async Task ExecutePreActionAsync(TypeMap typeMap, CancellationToken token)
    {
        if (PreAction == PreAction.None)
        {
            return;
        }

        SqlBulkCopyLogMessages.ExecutingPreAction(_logger, PreAction.ToString(), exception: null);

        switch (PreAction)
        {
            case PreAction.DeleteAllRecords:
                foreach (var table in CollectPreActionTables(typeMap))
                {
                    await ExecuteSqlCommandAsync
                    (
                        $"DELETE FROM {table}",
                        token
                    ).ConfigureAwait(false);
                }
                break;

            case PreAction.TruncateTable:
                foreach (var table in CollectPreActionTables(typeMap))
                {
                    await ExecuteSqlCommandAsync
                    (
                        $"TRUNCATE TABLE {table}",
                        token
                    ).ConfigureAwait(false);
                }
                break;

            case PreAction.CustomAction:
                EnsureConnectionAvailable("PreAction.CustomAction");
                var preAction = PreLoadCustomAction
                    ?? throw new InvalidOperationException("PreAction is CustomAction but PreLoadCustomAction is null.");
                var parameters = new PreLoadActionParameters
                (
                    _connection!,
                    _transaction,
                    typeMap.SchemaName,
                    typeMap.TableName,
                    _bulkCopyTimeout,
                    typeMap.Columns,
                    _logger,
                    token
                );
                await preAction(parameters).ConfigureAwait(false);
                break;
        }
    }



    private async Task ExecutePostActionAsync(TypeMap typeMap, CancellationToken token)
    {
        if (PostAction == PostAction.None)
        {
            return;
        }

        SqlBulkCopyLogMessages.ExecutingPostAction(_logger, PostAction.ToString(), exception: null);

        switch (PostAction)
        {
            case PostAction.CustomAction:
                EnsureConnectionAvailable("PostAction.CustomAction");
                var postAction = PostLoadCustomAction
                    ?? throw new InvalidOperationException("PostAction is CustomAction but PostLoadCustomAction is null.");
                var parameters = new PostLoadActionParameters
                (
                    _connection!,
                    _transaction,
                    typeMap.SchemaName,
                    typeMap.TableName,
                    _bulkCopyTimeout,
                    typeMap.Columns,
                    _logger,
                    token
                );
                await postAction(parameters).ConfigureAwait(false);
                break;
        }
    }



    private Task ExecuteSqlCommandAsync(string commandText, CancellationToken token)
    {
        if (_commandExecutor is null)
        {
            // Mirrors EnsureConnectionAvailable's contract for CustomAction:
            // a SQL-issuing pre/post action requires either a public-ctor
            // SqlConnection (which constructs the executor) or — in tests —
            // an explicitly injected ISqlCommandExecutor on the internal
            // ctor. Public-API callers can never see this path because every
            // public constructor populates _commandExecutor.
            throw new InvalidOperationException
            (
                "Cannot execute SQL command without a SqlConnection or ISqlCommandExecutor. " +
                "Use a constructor that accepts a SqlConnection."
            );
        }

        return _commandExecutor.ExecuteNonQueryAsync(commandText, _bulkCopyTimeout, token);
    }



    private void EnsureConnectionAvailable(string operation)
    {
        if (_connection is null)
        {
            throw new InvalidOperationException
            (
                $"Cannot perform '{operation}' without a SqlConnection. " +
                "Use a constructor that accepts a SqlConnection."
            );
        }
    }



    /// <summary>
    /// Copies every member of <paramref name="options"/> onto the loader's backing fields. The values are
    /// not re-validated here: the range checks (for example <see cref="BatchSize"/> below <c>1</c>) run in the
    /// <c>init</c> accessors of <see cref="SqlBulkCopyLoaderOptions{TRecord}"/> when the record is built.
    /// A <see langword="null"/> record leaves the defaults.
    /// </summary>
    private void ApplyOptions(SqlBulkCopyLoaderOptions<TRecord>? options)
    {
        if (options is null)
        {
            return;
        }

        _batchSize = options.BatchSize;
        _bulkCopyTimeout = options.BulkCopyTimeout;
        _destinationTableName = options.DestinationTableName;
        _destinationSchemaName = options.DestinationSchemaName;
        _enableDataValidation = options.EnableDataValidation;
        _isDryRun = options.IsDryRun;
        _validationFailureBehavior = options.ValidationFailureBehavior;
        _onValidationFailed = options.OnValidationFailed;
        _onNestedValidationFailed = options.OnNestedValidationFailed;
        _preAction = options.PreAction;
        _preLoadCustomAction = options.PreLoadCustomAction;
        _postAction = options.PostAction;
        _postLoadCustomAction = options.PostLoadCustomAction;
    }
}
