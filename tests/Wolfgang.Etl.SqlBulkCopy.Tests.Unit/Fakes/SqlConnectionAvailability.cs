using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using Microsoft.Data.SqlClient;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit.Fakes;

/// <summary>
/// Skips a test that needs a real, unopened <see cref="SqlConnection"/> where
/// Microsoft.Data.SqlClient cannot create one: its performance-counter initializer fails on
/// some runners, and the netstandard2.0 asset net5.0-net7.0 bind throws outright.
/// </summary>
internal static class SqlConnectionAvailability
{
    private static readonly Lazy<bool> Constructible = new(IsConstructible, LazyThreadSafetyMode.PublicationOnly);



    public static void SkipUnlessConstructible()
    {
        Skip.IfNot(Constructible.Value, "Microsoft.Data.SqlClient cannot initialize on this runner.");
    }



    // Infrastructure check: which branch runs depends on the runner's SqlClient asset, not on
    // the code under test.
    [ExcludeFromCodeCoverage]
    private static bool IsConstructible()
    {
        try
        {
            using var probe = new SqlConnection("Server=.;Encrypt=True;");
            return true;
        }
        catch (Exception ex) when (ex is TypeInitializationException or PlatformNotSupportedException)
        {
            return false;
        }
    }
}
