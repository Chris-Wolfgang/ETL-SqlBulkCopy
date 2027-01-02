using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;

/// <summary>
/// Test fake for <see cref="ISqlCommandExecutor"/> that records every
/// command text, timeout and token without touching a SQL Server. Lets unit
/// tests verify the loader's pre/post-action orchestration (switch on
/// <c>PreAction</c> / <c>PostAction</c>, command-text construction) without
/// the integration-test rig.
/// </summary>
internal sealed class FakeSqlCommandExecutor : ISqlCommandExecutor
{
    private readonly List<(string CommandText, int CommandTimeout, CancellationToken Token)> _executedCommands = new();



    /// <summary>
    /// Every command issued to this executor, in the order it was issued.
    /// </summary>
    public IReadOnlyList<(string CommandText, int CommandTimeout, CancellationToken Token)> ExecutedCommands => _executedCommands;



    /// <summary>Runs on every command, so a test can act while the pre-action is in progress.</summary>
    public System.Action? OnExecute { get; set; }



    /// <inheritdoc />
    public Task ExecuteNonQueryAsync(string commandText, int commandTimeout, CancellationToken cancellationToken)
    {
        _executedCommands.Add((commandText, commandTimeout, cancellationToken));
        OnExecute?.Invoke();
        return Task.CompletedTask;
    }
}
