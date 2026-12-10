// SourceLink PDB gates — the mechanical preconditions for F11-into-source.
//
// Interactive-debugger step-into is not automatable in an ordinary CI job, but
// the things that make it work ARE: the assembly's PDB must be portable (not
// full-format), it must carry a SourceLink CustomDebugInformation record, that
// record must map this repo's source paths to GitHub raw URLs, and those URLs
// must actually resolve. If all of those hold, F11-into-source works by
// construction; if any breaks, a consumer's debugger silently falls back to
// decompiled placeholders.
//
// Refs #96.

using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Reflection.Metadata;
using System.Text;
using System.Text.Json;
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.SourceLink;

public class SourceLinkPdbTests
{
    private const string RepoSlug = "Chris-Wolfgang/ETL-SqlBulkCopy";


    private const string RuntimePdbFileName = "Wolfgang.Etl.SqlBulkCopy.pdb";


    private const string RawHost = "raw.githubusercontent.com";


    private static readonly Guid SourceLinkGuid = new("CC110556-A091-4D38-9FEC-25AB9A351A6A");


    // One long-lived client rather than one per call: HttpClient is thread-safe,
    // and per-call instances exhaust sockets under load. Holding it in a static
    // field also removes the `using` statement whose object initializer was the
    // disposal hazard flagged separately.
    private static readonly HttpClient Http = new() { Timeout = TimeSpan.FromSeconds(15) };



    /// <summary>
    /// Portable PDBs start with the four bytes 'B','S','J','B' — the ECMA-335
    /// metadata-blob magic. Full-format Windows PDBs start with
    /// "Microsoft C/C++ MSF 7.00". SourceLink is portable-PDB only, so
    /// full-format is an immediate fail.
    /// </summary>
    [Fact]
    public void Runtime_pdb_is_portable_format()
    {
        var pdbPath = LocateRuntimePdb();
        Assert.True(File.Exists(pdbPath), $"Runtime PDB not found at {pdbPath}");

        Span<byte> magic = stackalloc byte[4];
        using (var fs = File.OpenRead(pdbPath))
        {
            Assert.Equal(4, fs.Read(magic));
        }

        Assert.Equal((byte)'B', magic[0]);
        Assert.Equal((byte)'S', magic[1]);
        Assert.Equal((byte)'J', magic[2]);
        Assert.Equal((byte)'B', magic[3]);
    }



    /// <summary>
    /// The runtime PDB must carry a SourceLink record whose JSON maps this
    /// repo's source paths to GitHub raw URLs. Third-party packages contribute
    /// their own mappings, so only entries pointing at this repo are asserted.
    /// </summary>
    [Fact]
    public void Runtime_pdb_has_sourcelink_pointing_at_github_raw()
    {
        var mappings = ReadOurSourceLinkMappings();

        Assert.NotEmpty(mappings);

        foreach (var (_, url) in mappings)
        {
            AssertIsOurRawGitHubUrl(url);
        }
    }



    /// <summary>
    /// Resolves a real source URL out of the SourceLink mapping and checks that
    /// GitHub serves it. This is what catches a force-pushed or deleted commit
    /// that would leave a consumer's debugger with a dead raw URL — the
    /// structural checks above cannot see that.
    /// </summary>
    /// <remarks>
    /// A SourceLink mapping is a prefix pair, e.g.
    /// <c>"/_/*" -&gt; "https://raw.githubusercontent.com/{slug}/{sha}/*"</c>.
    /// Probing the mapping value verbatim is useless: it still contains the
    /// literal <c>*</c> and would 404 for that reason alone. A real URL only
    /// exists once an actual document path is substituted into it, which is
    /// what this test does. The HTTP probe runs only when the URL carries the
    /// commit CI checked out (<c>GITHUB_SHA</c>), the one SHA known to exist on
    /// GitHub; a local build at an unpushed commit would 404 for that reason
    /// alone (#733). See <see cref="IsProbeableFromThisRun"/>.
    /// </remarks>
    [Fact]
    public async Task Sourcelink_github_raw_url_resolves_for_a_real_source_file()
    {
        var probeUrl = BuildProbeUrl(ReadOurSourceLinkMappings());

        Assert.True(probeUrl is not null, "No .cs document in the PDB matched one of this repo's SourceLink mapping prefixes.");

        if (IsProbeableFromThisRun(probeUrl, Environment.GetEnvironmentVariable("GITHUB_SHA")))
        {
            // 200 is the pass. 403/429 is GitHub rate-limiting the runner and 5xx is
            // GitHub itself, infra noise rather than a SourceLink defect; null means the
            // network was unreachable (see TryGetStatusCodeAsync). Anything else - 404
            // (the SHA or path does not resolve), 401, 410, a redirect - fails (#733).
            var status = await TryGetStatusCodeAsync(probeUrl);

            Assert.True
            (
                status is null or HttpStatusCode.OK or HttpStatusCode.Forbidden or HttpStatusCode.TooManyRequests
                    || (int)status >= 500,
                $"SourceLink URL returned {status} — it does not resolve: {probeUrl}"
            );
        }
    }



    // ------------------------------------------------------------------


    /// <summary>
    /// Asserts that <paramref name="url"/> is an absolute HTTPS URL served by
    /// GitHub's raw host whose path names this repository.
    /// </summary>
    /// <remarks>
    /// The host is compared for equality rather than with a substring test. A
    /// substring test would accept a look-alike host such as
    /// <c>raw.githubusercontent.com.example</c>, or an unrelated host carrying
    /// that text somewhere in its path, and so would not actually prove the
    /// mapping points where a debugger needs it to.
    /// </remarks>
    private static void AssertIsOurRawGitHubUrl(string url)
    {
        Assert.True
        (
            Uri.TryCreate(url, UriKind.Absolute, out var uri),
            $"SourceLink mapping is not an absolute URI: {url}"
        );

        Assert.Equal(Uri.UriSchemeHttps, uri.Scheme);
        Assert.Equal(RawHost, uri.Host, ignoreCase: true);

        Assert.True
        (
            uri.AbsolutePath.StartsWith($"/{RepoSlug}/", StringComparison.OrdinalIgnoreCase),
            $"SourceLink mapping path does not name {RepoSlug}: {uri.AbsolutePath}"
        );
    }



    private static string LocateRuntimePdb()
    {
        // ProjectReference copies the runtime assembly's PDB into this test
        // project's output directory.
        return Path.Combine(AppContext.BaseDirectory, RuntimePdbFileName);
    }



    /// <summary>
    /// Returns the SourceLink prefix mappings that point at this repository,
    /// as (localPathPrefix, urlPrefix) pairs with the trailing '*' removed.
    /// </summary>
    private static List<(string LocalPrefix, string UrlPrefix)> ReadOurSourceLinkMappings()
    {
        var pdbPath = LocateRuntimePdb();
        Assert.True(File.Exists(pdbPath), $"Runtime PDB not found at {pdbPath}");

        using var stream = File.OpenRead(pdbPath);
        using var provider = MetadataReaderProvider.FromPortablePdbStream(stream);
        var reader = provider.GetMetadataReader();

        var payload = ReadSourceLinkPayload(reader);
        Assert.False(string.IsNullOrEmpty(payload), "PDB has no SourceLink CustomDebugInformation record.");

        using var doc = JsonDocument.Parse(payload);
        Assert.True
        (
            doc.RootElement.TryGetProperty("documents", out var documents),
            $"SourceLink payload has no 'documents' property: {payload}"
        );

        // Deliberately a loose, slug-only filter. Its job is to separate our
        // mappings from the ones third-party packages contribute, nothing
        // more. Applying the strict host check here instead would mean a
        // mapping with the right repo but a WRONG host got silently filtered
        // out, and the only symptom would be an empty-collection failure.
        // Selecting it loosely and asserting strictly reports the actual
        // defect. See AssertIsOurRawGitHubUrl.
        return documents
            .EnumerateObject()
            .Select(entry => (entry.Name, Url: entry.Value.GetString()))
            .Where(entry => entry.Url is not null && entry.Url.Contains(RepoSlug, StringComparison.OrdinalIgnoreCase))
            .Select(entry => (entry.Name.TrimEnd('*'), entry.Url!.TrimEnd('*')))
            .ToList();
    }



    /// <summary>
    /// Picks a source document from the PDB, matches it against a SourceLink
    /// prefix mapping and substitutes the remainder into the URL, yielding a
    /// URL that names an actual file. Returns <c>null</c> when nothing matches.
    /// </summary>
    private static string? BuildProbeUrl(List<(string LocalPrefix, string UrlPrefix)> mappings)
    {
        var pdbPath = LocateRuntimePdb();
        using var stream = File.OpenRead(pdbPath);
        using var provider = MetadataReaderProvider.FromPortablePdbStream(stream);
        var reader = provider.GetMetadataReader();

        return reader.Documents
            .Select(handle => reader.GetString(reader.GetDocument(handle).Name))
            .Where(name => name.EndsWith(".cs", StringComparison.OrdinalIgnoreCase))
            .SelectMany
            (
                name => mappings
                    .Where(m => m.LocalPrefix.Length > 0 && name.StartsWith(m.LocalPrefix, StringComparison.OrdinalIgnoreCase))
                    .Select(m => m.UrlPrefix + name.Substring(m.LocalPrefix.Length).Replace('\\', '/'))
            )
            .FirstOrDefault();
    }



    /// <summary>
    /// <c>true</c> when <paramref name="url"/> names the commit this CI run checked
    /// out. SourceLink writes HEAD's SHA into the PDB whether or not that commit
    /// is pushed, so outside CI (no <c>GITHUB_SHA</c>) or at another commit the
    /// probe could only report "unpushed", not a SourceLink defect (#733).
    /// </summary>
    private static bool IsProbeableFromThisRun([NotNullWhen(true)] string? url, string? githubSha) =>
        url is not null
        && !string.IsNullOrEmpty(githubSha)
        && url.Contains("/" + githubSha + "/", StringComparison.OrdinalIgnoreCase);



    /// <summary>
    /// Infrastructure check: the HTTP status GitHub returns for
    /// <paramref name="url"/>, or <c>null</c> when the network is unreachable or
    /// the request times out. The deterministic checks above carry the per-PR
    /// gate, so an infra outage must not fail the test.
    /// </summary>
    /// <remarks>
    /// Excluded from coverage because its catch branches only run when the
    /// runner has no network, which never happens in CI; it is the one
    /// exclusion the coverage policy allows (a dedicated infrastructure check).
    /// </remarks>
    [ExcludeFromCodeCoverage]
    private static async Task<HttpStatusCode?> TryGetStatusCodeAsync(string url)
    {
        try
        {
            using var response = await Http.GetAsync(url, HttpCompletionOption.ResponseHeadersRead);
            return response.StatusCode;
        }
        catch (HttpRequestException)
        {
            return null;
        }
        catch (TaskCanceledException)
        {
            return null;
        }
    }



    private static string ReadSourceLinkPayload(MetadataReader reader) =>
        reader.CustomDebugInformation
            .Select(reader.GetCustomDebugInformation)
            .Where(cdi => reader.GetGuid(cdi.Kind) == SourceLinkGuid)
            .Select(cdi => Encoding.UTF8.GetString(reader.GetBlobBytes(cdi.Value)))
            .FirstOrDefault()
        ?? string.Empty;
}
