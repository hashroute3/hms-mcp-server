# Contributing

Bug reports, new checks for `diagnose_table` and compatibility fixes are
welcome.

## Reporting a problem

Open an [issue](https://github.com/hashroute3/hms-mcp-server/issues) with:

- the tool and the arguments you called it with;
- what it returned, and what you expected;
- the metastore version (`get_metastore_info` reports it) and which engines
  write to it, if the problem is about a particular table.

Please strip table names, locations and parameters you'd rather not publish.
Security problems go through private reporting instead; see
[SECURITY.md](SECURITY.md).

## Sending a change

1. Fork the repository and create a branch from `main`.
2. Make the change, with tests (see below).
3. Run the checks locally:

   ```bash
   uv sync
   uv run ruff check . && uv run ruff format --check .
   uv run pytest                            # unit tests

   # Live tests against real metastores in Docker (port 19083):
   scripts/live_test.sh 3.1.3 4.0.1 4.2.1
   ```

4. Open a pull request that explains the change. Add a line to the
   unreleased section of [CHANGELOG.md](CHANGELOG.md) for anything a user
   would notice.

## Requirements for a change

- **Stay read-only.** Tools may only call metastore methods that read. A
  change that adds a write call to `src/` will not be merged.
- **Stay bounded.** New lists take a limit capped by `HMS_MAX_RESULTS`, say
  when they are truncated, and never send a Thrift i16 (`max_parts`) above
  32767.
- **Test both ways.** Unit tests run against the fake client in
  `tests/fakes.py`; extend it when you call a new Thrift method. Anything that
  depends on real metastore behaviour also gets a live test in
  `tests/test_live.py`, seeded in `tests/live_seed.py`.
- **Annotate tools.** New tools use the shared read-only annotations in
  `server.py`.

## Regenerating the Thrift bindings

The bindings in `src/hive_metastore_mcp/thrift_gen` are generated; don't edit
them. To move to a newer Hive IDL, replace `thrift/hive_metastore.thrift` with
the file from the Apache Hive release, update the version in
`scripts/thrift_header.txt`, `scripts/generate_thrift.sh` and `NOTICE`, and
run `scripts/generate_thrift.sh` (it needs Docker).

## Releases

The maintainer bumps the version in `pyproject.toml` and both versions in
`server.json`, dates the CHANGELOG entry, and pushes a `vX.Y.Z` tag. The release
workflow checks that the versions match, builds the package, publishes it to
PyPI through trusted publishing, creates a GitHub release whose files are signed
with Sigstore, and publishes `server.json` to the MCP Registry.
