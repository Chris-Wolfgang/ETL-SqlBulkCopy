using System;
using System.IO;
using System.Net;
using System.Net.Sockets;
using Wolfgang.Etl.SqlBulkCopy.Tests.Integration.Fixtures;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration;

/// <summary>
/// Pins which container-start failures <see cref="SqlServerFixture"/> treats as
/// "Docker is unavailable, skip" and which propagate as real failures. These run
/// without a container: the classification is a pure function of the exception.
/// </summary>
public class SqlServerFixtureTests
{
    [Fact]
    public void IsDockerUnavailable_when_exception_is_IOException_returns_true()
    {
        Assert.True(SqlServerFixture.IsDockerUnavailable(new IOException("pipe not found")));
    }



    [Fact]
    public void IsDockerUnavailable_when_AggregateException_wraps_SocketException_returns_true()
    {
        var ex = new AggregateException(new SocketException((int)SocketError.ConnectionRefused));

        Assert.True(SqlServerFixture.IsDockerUnavailable(ex));
    }



    [Fact]
    public void IsDockerUnavailable_when_exception_is_PlatformNotSupportedException_returns_true()
    {
        Assert.True(SqlServerFixture.IsDockerUnavailable(new PlatformNotSupportedException()));
    }



    [Fact]
    public void IsDockerUnavailable_when_exception_is_named_DockerUnavailableException_returns_true()
    {
        // The real Testcontainers type, which the fixture matches by simple type name.
        var ex = new DotNet.Testcontainers.Builders.DockerUnavailableException("Docker is either not running or misconfigured.");

        Assert.True(SqlServerFixture.IsDockerUnavailable(ex));
    }



    [Theory]
    [InlineData(HttpStatusCode.InternalServerError, "daemon error")]
    [InlineData(HttpStatusCode.NotFound, "manifest unknown")]
    public void An_error_reported_by_a_running_daemon_is_not_an_unavailable_Docker(HttpStatusCode status, string message)
    {
        var ex = new Docker.DotNet.DockerApiException(status, message);

        Assert.False(SqlServerFixture.IsDockerUnavailable(ex));
    }



    [Fact]
    public void IsDockerUnavailable_when_ArgumentException_names_DockerEndpointAuthConfig_returns_true()
    {
        var ex = ArgumentExceptionNaming("DockerEndpointAuthConfig", "Docker is not installed.");

        Assert.True(SqlServerFixture.IsDockerUnavailable(ex));
    }



    [Fact]
    public void IsDockerUnavailable_when_ArgumentException_names_another_parameter_returns_false()
    {
        var ex = ArgumentExceptionNaming("image", "Bad image tag.");

        Assert.False(SqlServerFixture.IsDockerUnavailable(ex));
    }



    [Fact]
    public void IsDockerUnavailable_when_AggregateException_has_no_inner_exception_returns_false()
    {
        Assert.False(SqlServerFixture.IsDockerUnavailable(new AggregateException()));
    }



    [Fact]
    public void IsDockerUnavailable_when_exception_is_unrelated_returns_false()
    {
        Assert.False(SqlServerFixture.IsDockerUnavailable(new InvalidOperationException("fixture bug")));
    }



    // Testcontainers throws ArgumentException naming its own builder parameters
    // (e.g. DockerEndpointAuthConfig), which are not parameters of this test. Passing
    // the name through a parameter keeps that faithful without a literal paramName
    // that analyzers (S3928, MA0015, NotResolvedInText) flag as unresolvable here.
    private static ArgumentException ArgumentExceptionNaming(string paramName, string message) =>
        new(message, paramName);
}
