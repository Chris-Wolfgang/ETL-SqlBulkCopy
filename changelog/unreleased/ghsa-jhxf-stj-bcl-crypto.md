type: fix

The package now depends on the patched `System.Text.Json` 11.0.1 (below `net8.0`) and `Microsoft.Bcl.Cryptography` 11.0.1 (below `net10.0`) instead of the versions affected by CVE-2026-128145 (GHSA-jhxf-6qff-p2jg) that `Microsoft.Data.SqlClient` brings in.
