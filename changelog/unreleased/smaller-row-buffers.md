type: fix

The loader no longer allocates `BatchSize`-sized row buffers up front: buffers start at 1,024 rows and grow to `BatchSize` as rows arrive, and a nested-table buffer is created only for the first child and reused across flushes, so a 10-row load with `BatchSize = 1_000_000` allocates about 9 KB instead of about 15 MB.
