# Client contract

Every folder in `clients/` is one row group in the table and follows the same contract, so the harness can run
any client the same way.

## Files

| File | Purpose |
|---|---|
| `client.toml` | Name, the project's website (`url`, linked from the name in the table), the path of the example in the folder (`example`, linked from the Example column), section (`library`, `engine`, `product`, `managed-spark`), where releases are published and where the version is pinned |
| `example.*` | The snippet customers copy: connect with the catalog settings and read a few rows. Nothing else |
| `run.sh` | Entry point: `clients/<id>/run.sh <plan.json> <out.json>`, run from the repository root |
| `README.md` | What the client needs beyond the catalog settings, such as a data source or a federated catalog, and how its API returns a type. Optional |
| checks (any name) | The checks below. They import or call the connection code of `example.*`, never a copy of it |

`run.sh` reads the settings through `harness/env.sh` (a local `.env`, the environment in CI) and installs what the
client needs itself, pinned to an exact version: `uv run --script` with inline metadata for Python, Maven for Java,
Cargo for Rust, a versioned download for anything else.

`client.toml` says where releases are published and where the client pins its version, so the release check can
raise it:

```toml
release = { pypi = "duckdb" }         # or maven = "group:artifact", crates, github = "owner/repo", dockerhub
pin = { match = 'duckdb==([0-9][^"]*)' }  # a regex whose one group is the pinned version
```

The release check replaces that group, in every match in every file of the client's folder, with the latest
stable release, then runs the client. Pin everything that has to move with the client's version (a Cargo crate
family) through the same `match`. A runtime built per release line of the client, such as Iceberg's Spark runtime,
is declared as `requires`:

```toml
requires = { maven = "org.apache.iceberg:iceberg-spark-runtime-{minor}_2.13", pin = 'ICEBERG = "([^"]+)"' }
```

The release check then takes the newest release whose `major.minor` line has that runtime, and raises the
runtime's own pin to its latest release. An integration crate that names the client's major as a dependency, such as
iceberg-datafusion for DataFusion, is declared by that dependency instead:

```toml
requires = { crates = "iceberg-datafusion", dependency = "datafusion", pin = '(?m)^iceberg[a-z-]* = "=([0-9][^"]*)"' }
```

The release check then takes the newest release that a release of the crate depends on, and raises the crate's
pin to the newest release that depends on it. A package that the client takes as a version range, such as
polars-iceberg for Polars, is declared without `{minor}`, and the release check raises its pin to its latest release:

```toml
requires = { pypi = "polars-iceberg", pin = 'polars-iceberg==([0-9][^"]*)' }
```

## Rules

* **Read only.** A client never writes to Cumulocity, the catalog or the lake, by any route, DataHub included: SQL
  it sends to the lake is `SELECT` only; session-local setup (a secret, an attached catalog or database
  object in the client's own session) writes nothing to the lake and is fine. The catalog principal is read-only anyway. Test data reaches the lake only through the
  harness, which posts it to Cumulocity like a device. Clients keep their default telemetry: Iceberg Java's
  scan-metrics reports go to the catalog's metrics endpoint, which Polaris 1.8 only logs (reporter `default`),
  so nothing reaches the catalog's database. If the catalog ever switches to a persisting reporter, turn the
  reports off with `rest-metrics-reporting-enabled=false`. A Spark service in the section `managed-spark` writes
  only to its platform; see [Spark services that copy into your platform](#spark-services-that-copy-into-your-platform).
* **No secrets in output.** Never print or write tokens, secrets or vended credentials, not even in error text you
  pass on; the harness scrubs `out.json` again, but logs it cannot.
* **Vended credentials only.** Configure no storage keys and no region, except as the named `s3-region`
  workaround. `run.sh` sources `harness/env.sh`, which loads the settings and keeps the machine's own AWS and
  Azure configuration away from the client.
* **Workarounds are named switches.** Run a check without switches first. Only if it fails, run it again with the
  switch that fixes it, and report `warn` with `"workaround": "<name>"`. A switch needed to connect at all, such
  as `tls`, is reported on `catalog-login` only; the other checks report how they behave once connected. Known
  names: `s3-region`, `token-refresh`, `case-insensitive-names`, `tls`, `filter-after-scan` (read without the
  row filter and filter the rows after the scan), `schema-order` (select the columns in the table's schema
  order), `lowercase-tables` (read the plan's tables whose names have no capitals in place of those whose names
  have: `lowercase` for the measurement table, `fixture.lowercase` for the fixture table, for a catalog that leaves
  out tables with mixed-case names). Everything in the README's catalog
  settings, the delegation header and the scope included, is standard configuration, never a workaround.
* **Pin what decides the result.** Pin the client and every library that reads the data (for example pyarrow)
  to exact versions, and name them in `build`.

## Spark services that copy into your platform

A client in the section `managed-spark` is the managed Spark service of a data platform. Its job reads the lake
through the catalog, as the Apache Spark client does, and writes a copy into the platform's storage, where the
platform's SQL engine queries it. These rules add to the rules above:

* **The same checks.** The test job ships `clients/spark/checks.py` and `harness/redact.py` to the platform and calls
  `run_checks(spark, plan, secret)` in the service's Spark session, so a cell differs from the Apache Spark row only
  where the service differs. `run.sh` submits the job with the platform's command-line tool, waits for it, and
  fetches `out.json` from cloud storage or the job's output. It passes the platform's CI identity to that tool in
  settings that `harness/env.sh` leaves alone.
* **Files.** Besides `example.*`, which connects and reads with the service's session and secret store, the folder
  holds two files. `gold.*` is the job that customers copy; it imports the connection code of `example.*`.
  `README.md` is the setup guide, with every step from the platform's identity to the query on the copy.
* **The check on the copy.** The test job also reports the column `copy`. With the code of `gold.*`, it writes the
  hourly statistics of the plan's measurement table in the window into the namespace reserved for the tests, then
  queries the copy with the platform's SQL engine. It is `ok` when the engine counts the same hours and the same
  number of measurements as the job wrote, and `inconclusive` when the window has no measurements.
* **Writes go to the platform only.** The job writes its copy into a namespace or schema reserved for the tests, and
  replaces it on every run. It never writes to Cumulocity, the catalog, or the lake.
* **The platform's plumbing is standard configuration.** The steps of the setup guide that set up identity, secret,
  network egress, Iceberg JAR files, and the target table are configuration, never workarounds. A setting that a
  named switch covers, such as the region, stays a workaround. A run with an Iceberg version other than the
  platform's own gets a version of its own in the results.
* **Record what the platform decides.** Pin what you can choose, such as the runtime line or release label and the
  JAR files you add. Declare no `release` or `pin` in `client.toml`. Record the rest in `version` and `build`.
  `version` is the runtime's exact version followed by the Iceberg version that actually loaded
  (`IcebergBuild.version()`, or the version in the name of its JAR file where the platform's build reports
  `unspecified`), such as `2.3.43+iceberg.1.9.0`, so that a new Iceberg version under the same runtime gets a new
  result. `build` names the JAR file that Iceberg loaded from and the commit it was built from.
* **Secrets from the secret store.** The job reads the catalog credential from the platform's secret store, never
  from a job argument or a property that the platform logs. Each platform gets a catalog principal of its own, so
  you can revoke one without touching the others. The job's identity has no access to the lake's bucket, so a
  passing S3 cell shows that the job read with the catalog's vended credentials.
* **Bounded time.** `run.sh` sets a time limit on the platform side, so a job that hangs ends there. A run without
  client names leaves these clients out; they run in a workflow of their own, which shares the `fixtures`
  concurrency group with the weekly run, so the time limit also bounds how long one platform can hold up the next
  run.

## Checks (no fixtures needed)

The plan names the tables, the device (`source`) and a past time window `[from, to)` of two days, with the midnight
(UTC) between them as `boundary`. Every count is over rows with `from <= time < to`; the window is in the past, so
counts agree across clients.

| Column id | Check | `ok` when |
|---|---|---|
| `catalog-login` | OAuth2 client credentials with the explicit token endpoint and scope; list namespaces (a client that can list only tables lists tables) | the plan's namespaces are listed |
| `s3` | Read rows of the measurement table, with vended credentials only | at least one row comes back |
| `cdc-tables` | On the measurement table: `total`, `device` (`source = S`), `not_device` (`NOT (source = S)`), `before` (`time < boundary`), `after` (`time >= boundary`) | `device + not_device = total`, `before + after = total`, and `device`, `before`, `after` are all above 0 |
| `latest-tables` | On the latest table: `rows` = count of rows, `ids` = count of distinct `id` | `rows = ids` and both above 0 |

## Checks on the fixture data

The harness posts a fixture event for every run and waits until it is in the lake before any client runs. Before
the fixture, it commits a primer row to the same table (`runId` `<run_id>-primer`), so that the last snapshot before
`fixture.posted` is minutes old and the lake does not expire it during the run. The plan's `fixture` section names its tables and `run_id`, and `fixture.expect` holds every expected value. All
checks below read the run's row: the row of `fixture.table` with `runId = fixture.run_id`. These tables only
get appends, so no client needs delete support for them.

| Column id | Check | `ok` when |
|---|---|---|
| `identifiers` | The run's row of the escaped table (`plan.escaped`, column `runId`), and on the run's row of `fixture.table` the columns named in `expect.names` (camelCase, a dash, an escape, two reserved words) | the escaped table returns the row, and every column is found under its exact name with the expected value |
| `decimal` | The columns in `expect.decimals` | each equals its expected value **exactly**: compare as exact decimals (`BigDecimal`, Python `Decimal`), and convert a float exactly (`new BigDecimal(double)`, `Decimal(float)`), never through a short string form |
| `timestamps` | The column `expect.timestamp.column`, read with the session or process time zone set to `Asia/Kolkata` (UTC+05:30) | it is the instant `expect.timestamp.value`, to the millisecond |
| `nesting` | The leaf at `expect.nested.path` below `expect.nested.column`, through the client's own struct field access, and the list of structs `expect.list.column` | the leaf is `expect.nested.value`, and the list equals `expect.list.value` element by element (positions compared as exact decimals) |
| `large-values` | `expect.large.column` of the run's row, and the binary `data` of the row in `fixture.trash` with `id = fixture.event` whose `path` ends with `expect.binned.path_suffix` | the string has `chars` characters and `bytes` UTF-8 bytes, all of them `char`; the binary decodes as UTF-8 to `expect.binned.data` |
| `schema-evolution` | `expect.evolution.column` on the run's row and on the row with `runId = expect.evolution.baseline_run` | the run's row holds `expect.evolution.run`, the baseline row NULL |
| `incremental-read` | An incremental read of `fixture.table` from the last snapshot committed before `fixture.posted` to the first `append` snapshot committed after it, through the client's incremental or streaming API (not a filter on a full scan or a time-travel difference) | exactly one row comes back, the run's row |

Incremental reads of `latest_inventory` are not checked: its upserts are overwrite snapshots, which Iceberg's
incremental append scans reject by design. A client without an incremental read API reports `na` and cites it.

For a mismatch, put the expected and the actual value in `note`, shortened to what shows the difference. The check
before the clients has already confirmed that the run's rows are in the lake, so a client that does not find them
reports `fail`, not `inconclusive`. Check the type a value comes back as, not only its text: a decimal or a
timestamp that arrives as a string or a float does not pass.

Status values:

* `ok`, with no `note`: the table shows no footnote on a passing cell, so the client's setup goes in its
  `README.md`. `warn` when it passes only with a workaround.
* `fail`, with one factual sentence in `note`.
* `na`: the client does not support the feature, documented upstream or stated by an explicit error of the client.
  The `note` cites the source. In a column with an `unsupported` text in `columns.toml` (Incremental read),
  the ➖ cells share one footnote that lists each client with its `source`: that citation in short, such as
  `duckdb/duckdb-iceberg#1355` or a documentation URL without `https://`.
* `inconclusive`: a precondition was checked and does not hold, for example a table with no snapshot. Zero rows
  alone is not enough: a table that has a snapshot but reads as empty is a `fail`.

## Output

`out.json`:

```json
{
  "client": "pyiceberg",
  "version": "0.12.0",
  "build": "pyiceberg 0.12.0, pyarrow 22.0.0",
  "checks": {
    "cdc-tables": {"status": "ok", "data": {"total": 172800, "device": 86400, "not_device": 86400, "before": 86400, "after": 86400}},
    "latest-tables": {"status": "na", "footnote": "pyiceberg-equality-deletes",
                      "note": "PyIceberg raises on equality deletes (apache/iceberg-python#1210)"}
  }
}
```

`version` is the version of the row's client, `build` everything else that decides the result. `note` is one
factual sentence for the footnote. When the cause lies in a library the client is built on, or in a service it reads
the catalog through, and other clients share it, `footnote` names the entry of `footnotes.toml` that states it: the
table then shows that footnote once, for all the clients that name it, and the client's `note` stays in the result.
`data` carries the counts, so the harness can compare clients; it is not shown in the table.

## Wording

Call what Cumulocity Streaming Lake Ingestion writes the *lakehouse*, not the lake: structured Iceberg tables behind
a catalog. The README uses the term. Other text and identifiers, such as the catalog name `lake` in the examples,
change when they are edited for another reason.
