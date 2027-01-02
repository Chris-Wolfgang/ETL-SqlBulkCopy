using System.Collections.Generic;
using System.Threading.Tasks;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;

/// <summary>
/// Pre- and post-load delegates that record the parameters of every invocation, so a test can
/// prove an action ran, what it was given, or that it did not run.
/// </summary>
internal sealed class RecordingCustomActions
{
    /// <summary>The parameters of every pre-load invocation, in order.</summary>
    public List<PreLoadActionParameters> PreLoadCalls { get; } = new();

    /// <summary>The parameters of every post-load invocation, in order.</summary>
    public List<PostLoadActionParameters> PostLoadCalls { get; } = new();



    public Task PreLoadAsync(PreLoadActionParameters parameters)
    {
        PreLoadCalls.Add(parameters);
        return Task.CompletedTask;
    }



    public Task PostLoadAsync(PostLoadActionParameters parameters)
    {
        PostLoadCalls.Add(parameters);
        return Task.CompletedTask;
    }
}
