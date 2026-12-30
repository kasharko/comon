# CoMon

CoMon is a home network diagnostics project. The current demo simulates
one operation with a fake clock. It sends no network traffic and saves
no recordings. The Python recording service can save a series of synthetic
measurements to SQLite.

## Run the demo

Use [uv](https://docs.astral.sh/uv/) with Python 3.12 or 3.13.
To keep the virtual environment outside the checkout, set
`UV_PROJECT_ENVIRONMENT` to a dedicated absolute path before running uv.

```sh
uv sync --locked --group dev --python 3.13
uv run --locked python -m comon demo
```

```text
Synthetic demo (offline)
Connection time = 10 ms
Total time = 30 ms
```

## Validate a recording configuration

The Python API accepts version 1.0 JSON up to 64 KiB. This example
prints the settings after defaults are applied and starts no measurements.

```sh
uv run --locked python - <<'PY'
import json
from comon.configuration import parse_configuration

config = parse_configuration("""
{
  "schema_version": "1.0",
  "duration_s": 3600,
  "probes": [{"id": "demo", "retain": ["demo.total"]}]
}
""")
print(json.dumps(config.snapshot(), indent=2))
print(config.config_hash)
PY
```

Each probe ID appears once. Disabled probes and unused targets belonging
to them are removed before hashing. An empty probe list selects offline
mode. Omit `retain` to keep all metrics or use `[]` to keep only attempt
metadata. `ChartPreferences.visible` controls display separately.
Pass the parsed configuration to `Session` and its `snapshot()` to storage.

TCP settings support planning and injected synthetic fixtures. No TCP
implementation, DNS lookup or target approval is included at this stage.

```json
{
  "schema_version": "1.0",
  "targets": [{"id": "web", "host": "example.com", "families": [4]}],
  "probes": [{"id": "tcp", "targets": ["web"], "interval_s": 20,
              "timeout_ms": 5000, "max_attempts": 1}]
}
```

Use at most eight distinct public targets. Hostnames default to both
families. For IP literals specify only their matching family. TCP accepts
intervals of at least 5 seconds and timeouts up to 5000 ms. Duration
defaults to one hour. Provisional limits are 31 days and three attempts
including the first. The default `recording_limit_bytes` is 1 GiB and
`daily_traffic_bytes` is 100 MiB.

## Preview measurement counts

`build_plan` accepts a validated configuration and performs no network I/O.
The same input always produces the same dependency-first list. Each row
describes a recurring operation for one target and family, or a local
operation. `implemented` indicates whether a probe implementation exists.
It does not grant permission to run it.

```sh
uv run --locked python - <<'PY'
import json
from comon.configuration import parse_configuration
from comon.planner import build_plan

config = parse_configuration("""
{
  "schema_version": "1.0",
  "duration_s": 3600,
  "targets": [
    {"id": "a", "host": "a.example.com", "families": [4]},
    {"id": "b", "host": "b.example.com", "families": [4]}
  ],
  "probes": [{"id": "tcp", "targets": ["a", "b"], "max_attempts": 2}]
}
""")
print(json.dumps(build_plan(config).preview(), indent=2))
PY
```

At the default 20-second interval the example requests 360 TCP measurements
and allows for 360 hostname lookups. The 720 planned operations can reach
1,440 attempts if each needs one retry. Numeric addresses skip lookup.
A partial final interval counts once. Per-minute figures are averages over
the run, not peak rates. Sample counts include one slot per retained metric
per scheduled measurement before retries, even if its value is unavailable.

Compatible prerequisites with the same probe, target and family are shared.
Conflicting intervals, deadlines or attempt limits are rejected. Budget
checks, start times and real TCP connections are outside this preview.

## Check recording and export budgets

Call `preview_recording` outside the event loop. Pass existing directories
for the recording and, optionally, the intended export volume. This reads
disk capacity and free space without creating files or contacting targets.

```sh
uv run --locked python - <<'PY'
import json
from pathlib import Path
from comon.budgets import preview_recording
from comon.configuration import parse_configuration

config = parse_configuration("""
{
  "schema_version": "1.0",
  "duration_s": 3600,
  "targets": [{"id": "web", "host": "example.com", "families": [4]}],
  "probes": [{"id": "tcp", "targets": ["web"], "max_attempts": 2}]
}
""")
print(json.dumps(preview_recording(config, Path(".")), indent=2))
PY
```

The preview includes the operation plan and two **provisional** scenarios.
`scheduled` assumes one attempt per start. `conservative` uses every retry
and adds 50% to storage estimates. The assumptions are included in the
output. These scenarios are estimates, not statistical confidence limits.
CPU and observed traffic stay unknown. Traffic allows 512 bytes per
hostname lookup and 1,024 per TCP attempt. The daily check uses up to
24 hours of starts, even on multi-day runs. It cannot guarantee a billing limit.

SQLite growth includes rows, retained metrics, indexes, events and fixed
costs. Export size estimates JSON lines and the manifest separately.
Peak space includes logs, the SQLite write-ahead log (WAL), one staged
export and 1 MiB of export headroom. The WAL allowance assumes a 60-second
live export window. It budgets 64 KiB per possible operation in that window,
including setup lookups that can write suppression events. The conservative
estimate includes retries and the storage margin. Successful setup lookups
do not create measurement rows. Longer snapshots can require more space. Separate
volumes must each preserve the larger of 512 MiB and 5% of capacity.

For a planned export, pass the same existing parent directory as
`export_directory=exports` to both `preview_recording(config, directory, ...)`
and `run_recording(directory, config, ...)`. Startup rechecks available space
before opening a session. If the directories share a volume or you omit
`export_directory`, the recording volume must also fit the export workspace.

This check does not reserve space or start an export. CoMon keeps the path
out of the session settings and continues recording if the export drive
disconnects. Later, choose a new bundle directory such as `exports / "session-1"`
for `export_session`, which checks space again.

`fits` checks the conservative scenario against storage, traffic and start rate limits.
Review `violations` if false. When possible, `suggested_duration_s` gives
the longest shorter run that fits these estimates without changing intervals.
For a `rate_limit` violation, multiply remote intervals by
`required_interval_factor` and preview again. This includes lookups and all
retries. Shortening a run cannot fix its sustained start rate.

## Simulate scheduling offline

`Scheduler.advance()` returns work to start, IDs to cancel, skipped operations
with reasons and counts, and the delay until the next decision. Call it again
on completion or when the delay expires. Call `finish()` once per start, after
cleanup, including for cancellations. A decision requesting cancellation
defers new starts. Acknowledge cleanup, then call `advance()` again immediately
unless the run has ended. If processing a result late, pass the executor's
final clock reading as `finish(..., completed_at=reading)` for deadline checks.
Capacity stays occupied until acknowledgement. The scheduler opens no sockets
and starts no timers or database writes.

Remote work shares four slots. Specifying `control_targets` reserves one for
controls. Each control ID must identify a declared target used by an enabled
probe. The recorder checks these IDs before preparing the recording directory.
When eligible operations compete, the scheduler favors the one
with the fewest starts relative to its requested frequency. The oldest
previous start breaks ties. Each operation can wait for one occurrence
while its previous attempt finishes. The global
limit is one start per second on average with a burst of two. Each target and
each selected IP allows two active operations and one start every two seconds.
Two names resolving to the same IP therefore share its limits. Supply synthetic
addresses to `finish()` for lookup operations.

Two runs with the same configuration hash can reserve capacity for different
targets. To compare their scheduling policies, call
`store.execution_metadata(session_id)` on the local or imported recording.
`None` means the policy is unknown. Otherwise, `metadata.control_targets`
is a sorted tuple of unique target IDs. An empty tuple means no slot was
reserved. The selection leaves the configuration hash and experiment arms
unchanged.

Each dispatch reserves estimated traffic and database space before executor
entry. A retry needs its own reservation. If admitted work expires or is
cancelled before entry, its estimated charges remain in place and the skip
can still require storage. It adds no observed traffic.

`estimated_traffic_bytes` tracks dispatch estimates in the rolling 24-hour
window. `observed_traffic_bytes` totals bytes reported across the whole run.
Only the excess above each remote attempt's estimate is charged additionally,
for 24 hours from acknowledgement. Smaller reports do not refund the estimate.

The initial disk reading precedes database setup. Pass a fresh reading to
`advance(disk=...)` when it reflects setup and writes for finished attempts.
The scheduler still reserves space for active attempts, including those
awaiting cleanup, and for every new start until the next reading. If writes
are queued, wait for them to reach disk before refreshing. The built-in
recorder uses the initial reading and SQLite checks free space before writes.

`reserved_database_bytes` includes the setup allowance and all admitted
attempts across the run. A disk refresh never resets this cumulative estimate.
The writer independently checks actual database growth using SQLite page count
times page size, including the pending transaction. If a batch would put the
database above its initial size plus the recording limit, the batch rolls back
and earlier commits remain intact. Logs, WAL and export staging have separate
space allowances.

A missed wake by more than 250 ms drops stale work. A retry keeps the original
scheduled time, but its wait in the queue begins when cleanup is acknowledged.
The same rule applies to a measurement waiting for that lookup retry. Cleanup
still counts toward the recording duration and the next scheduled release.
Reported sleep counts toward the run duration and cancels outstanding work.
The next measurement keeps its original schedule.

Try a 16-second sleep just after the first measurement at a five-second
interval. Expect three skipped measurements and 4,000 ms until the next start.

```sh
uv run --locked python - <<'PY'
from comon.budgets import DiskSpace
from comon.configuration import parse_configuration
from comon.scheduler import Scheduler
from comon.timing import FakeClock

config = parse_configuration("""
{"schema_version":"1.0", "duration_s":30,
 "probes":[{"id":"demo", "interval_s":5}]}
""")
clock = FakeClock()
scheduler = Scheduler(config, clock.read, disk=DiskSpace(10**10, 8*10**9))
scheduler.finish(scheduler.advance().starts[0].id)
clock.suspend(16_000)
step = scheduler.advance()
print([(s.reason, s.count) for s in step.skipped], step.delay_ms)
PY
```

## Observation model

Each attempt produces one immutable observation identified by its session
UUID and sequence number (starting at 1). It records the probe ID, outcome,
last confirmed stage and one value per retained metric, including units.
Missing values use `None`. A measured zero stays zero.

Session metadata includes the device UUID, synthetic flag, schema and app
versions, and a SHA-256 hash of compact UTF-8 JSON with sorted object keys.
Array order matters. `installation_id(state_dir)` creates or reads a random
UUID in a private state directory. The demo uses a disposable ID in memory.

Observations carry OS, preset and probe versions, target and connection
details, and the last confirmed stage. The experiment arm records the plan.
Actual reuse is tracked separately and can be unknown. A retry links to
the preceding failure by sequence number and keeps its own metrics.

Scheduled, start and finish timestamps use UTC. Duration and lateness use
local monotonic milliseconds. The demo clock pauses during simulated sleep.
A discrepancy greater than 250 ms after accounting for reported sleep
flags a possible clock jump. Synchronization defaults to unknown. Idle time
is unknown across sleep or without a previous finish for the target and
family. Skipped work has no start or measured duration.

The recorder projects each scheduled UTC from the scheduler reading before
the release, using elapsed milliseconds. Waiting for a lookup or retry keeps
that original reference. Later releases use updated clock readings. For a
group of missed releases, the skipped row estimates the first due time and
the suppression event reports the count. A clock-jump flag indicates a
discrepancy across the gap. Its exact position within the gap is unknown.

## Portable observations

`comon.interchange.encode_observation` returns a single JSON string.
`decode_observation` validates it with Pydantic and restores the immutable
observation. Schema `1.0` requires all declared metrics. Schema `1.1`
allows an ordered subset when retention is selective. Omission means
excluded, while a retained but unavailable value is `null`.
Both use UTC timestamps ending in `Z`, explicit
`null` for missing values and a 64 KiB limit per UTF-8 record. Unknown
versions are rejected. See the [synthetic example](tests/fixtures/observation-v1.json).

For local sessions with a versioned configuration, SQLite writes require
exactly the retained metrics for each enabled probe, in registry order.
A mismatch on any observation rolls back the entire batch. Imported copies
omit the configuration snapshot, so import checks that each probe's retained
metric IDs stay consistent across observations.

## Save and inspect a synthetic measurement

The storage API uses a private application directory. Linux requires
owner-only access (0700 for the directory and 0600 for the database).
On Windows choose a directory with private inherited permissions.
Run these synchronous calls outside the asyncio event loop.

From the checkout, save one attempt and verify it after closing and reopening
SQLite. Each run adds a separate synthetic session.

```sh
uv run --locked python - <<'PY'
import asyncio
from pathlib import Path

from comon.probes import FakeClock, SyntheticProbe
from comon.service import run_demo
from comon.storage import open_store

directory = Path("build-codex/example")
sample = asyncio.run(run_demo(SyntheticProbe(FakeClock())))
with open_store(directory) as store:
    store.create_session(sample.session, {"probe": "demo"})
    store.save(sample)
with open_store(directory) as store:
    assert list(store.observations(sample.session.session_id)) == [sample]
    print(sample.session.session_id, store.session_status(sample.session.session_id), sample.values)
PY
```

Each save commits the attempt and all its metric values together. An
interruption before commit can lose that attempt. Inspect the database
with the SQLite shell to see the two rows per session (10 and 30 ms).

```sh
sqlite3 -readonly -header -column build-codex/example/recordings.sqlite3 \
  'SELECT a.session_id, a.sequence, a.outcome, m.metric_id, m.value, m.unit
   FROM attempts a JOIN metric_values m USING (session_id, sequence)
   ORDER BY a.session_id, a.sequence, m.position;'
```

## Background recording

Run a three-second synthetic recording. This uses the real event loop,
the scheduler and one SQLite writer thread. The example creates a private
directory with a random device ID and adds a new session on each run.

```sh
uv run --locked python - <<'PY'
import asyncio
from pathlib import Path

from comon.configuration import parse_configuration
from comon.recording import run_recording
from comon.storage import open_store

directory = Path("build-codex/series")
config = parse_configuration("""
{
  "schema_version": "1.0", "duration_s": 3,
  "probes": [{"id": "demo", "interval_s": 1}]
}
""")
report = asyncio.run(run_recording(directory, config))
key = report.session.session_id
with open_store(directory) as store:
    print(key, store.session_status(key), report.stats)
    for row in store.observations(key):
        print(row.sequence, row.timing.scheduled_utc, row.outcome, row.values)
PY
```

Expect three successes one second apart on an idle machine. The demo
simulates 10 ms to connect and 30 ms total. Actual elapsed time can vary.
The service checks the plan before opening a session. TCP and lookup work
require an explicitly supplied synthetic executor. No live adapter is enabled.

The recorder measures duration from executor entry to exit. A delay in
processing a finished result cannot turn an on-time success into a timeout.
Work that expires before executor entry is skipped. If the clock reports
suspend between dispatch and entry, the recorder skips the operation with
reason `suspend`, even if the deadline also passed. A skipped retry links
to the original failure. Suspend during execution cancels the attempt, and
results completed before suspend keep their outcome and duration.

A probe updates its `ProbeResult` as stages finish. Timeouts keep partial
values and can retry within the configured attempt count. Other failures
require an explicit retry request. A retry can only reference a failed
observation accepted by the writer. Both pass through the same ordered queue.

Skipped measurements have no start time or measured values. The writer
commits the skipped row and its `suppression` event together. A long gap
uses one row and a count. Skipped setup work and suppressed retries use
events alone. Exported events appear in `events.jsonl`.

Local writes and imports check each suppression's positive count and allow
at most one link. A `sequence` must identify a skipped row. A
`retry_of_sequence` must identify a failed attempt. Both links must match
the session, probe, target and address family. Setup events and queue overflow
summaries can omit both links. Other event kinds retain their details under
the existing event format checks.

The writer accepts up to 256 pending items by default, including the batch
being written. An available writer starts a batch at 32 items or once the
oldest item has waited 250 ms. SQLite attempts a WAL checkpoint after 128
pages to spread disk writes across the recording. A reader holding a snapshot
can delay a checkpoint.
A full queue drops the newest sample and increments `dropped`. The writer
groups overflow notices by operation and reason for saving at shutdown.
`committed` counts observations, including skipped rows. `events` counts
suppression events saved by the writer, including overflow summaries.
If the writer fails, `failed` counts unsaved queue items and each unsaved
overflow summary once, regardless of how many suppressions it groups.
The session creation transaction saves execution metadata separately.
An abrupt exit can lose uncommitted batches and these summaries.

While the queue is busy, the target is one completed commit per second.
`max_busy_gap_ms` measures the longest wait for a completed batch from the
previous commit or the oldest queued item, whichever came later. Idle time
is excluded. `late_commits` counts batches that exceeded one second.
Check these after recording. Slow disks, lock contention and long pauses
can still delay commits.

Cancelling the recording task prevents queued probes from starting, stops
active probes and drains accepted results. Cancellation during the final
drain also marks the session interrupted. The recorder waits for the writer
thread to exit even after repeated cancellation. SQLite failures wake the
recording and propagate to the caller. The writer rolls back a batch if SQLite page growth
exceeds the recording limit. WAL space is budgeted separately. Estimates
allow 256 database bytes and 512 export bytes per possible suppression event
before the storage margin, including setup operations. The preview also
allows 1 KiB for one execution metadata event per export before the margin.
`event_records` includes this event and potential suppressions.

## Recovery and database upgrades

The first open store owns writes until it closes. Other CoMon processes
can read the same recording while it runs. Leave `writer.lock` in place.
The operating system releases its lock when the process exits.

Use `store.session_status(session_id)` to check a recording. A new session
starts as `recording`. A clean storage shutdown marks it `completed`, even
if individual network attempts failed. A storage error marks it
`interrupted`. After a crash the next writable open marks unfinished
sessions `interrupted` and keeps committed measurements. Start a new
session to continue measuring.

Close older CoMon versions before upgrading. The first open of a version 1
database creates and checks a private `recordings-v1-*.sqlite3` backup in
the same directory before upgrading to version 2. Earlier recordings have
status `unknown` because version 1 did not track completion. Keep backups
private. They contain all sessions and settings.

CoMon checks free space before creating a session, backing up or writing
a batch. It reserves the larger of 512 MiB and 5% of the volume, allowing
64 KiB per incoming observation. This is an estimate. SQLite journals and
other applications also use space. On insufficient space the writer stops
and reports an error. Free space before starting another recording.
CoMon never deletes old sessions to make room.

## Export one private recording

Private export and import support Linux and Windows. Other platforms are
rejected before staging begins. Both operations require a new destination
directory and leave it untouched if another process creates it first.

Use a local filesystem for recordings. SQLite write-ahead logging lets the
writer commit while an export reads a consistent snapshot. Leave the
`-wal` and `-shm` files alone. A long export can temporarily grow the log.

Use a session UUID printed by the single-measurement example above.
Choose a new directory under an existing private parent. Run the synchronous
export outside the asyncio event loop.

```sh
uv run --locked python - <<'PY'
from pathlib import Path
from uuid import UUID
from comon.storage.export import export_session

session_id = UUID("REPLACE-WITH-SESSION-UUID")
export_session(Path("build-codex/example"), session_id, Path("build-codex/export"))
PY
uv run --locked python -m json.tool build-codex/export/manifest.json
```

- `manifest.json` records format version 1.0, session metadata, status,
  the last committed sequence (0 for an empty session), units, exclusions
  and the record count, byte count and SHA-256 digest of each data file.
- `observations.jsonl` contains one observation per line in sequence order.
- `events.jsonl` contains recorded events in ID order and can be empty.

New sessions created by `run_recording` include one `execution_metadata`
event with schema version `1.0` and the selected control IDs. The private
copy includes those IDs even if no measurement reached the target. Import
rejects duplicate metadata events, unknown metadata versions and invalid
or duplicate IDs. Older bundles without this event remain readable.

All three files reflect the same snapshot. Later commits stay in SQLite.
The export omits raw settings, markers, capabilities and uncommitted work.
It retains the configuration hash, identifiers, connection details and event
data. **Keep the directory private.** Checksums detect corruption and
cannot prove who created the recording.

Each UTF-8 record is limited to 64 KiB before the line feed. The complete
export is capped at 1 GiB. CoMon checks the destination's free space and
publishes the directory in one rename without replacing an existing path.
A process crash can leave a private `.comon-*` staging directory.

## Import a recording for offline inspection

Use the three-file export from the previous example and choose a new
destination outside it. Run this synchronous operation outside the event loop.

```sh
uv run --locked python - <<'PY'
from pathlib import Path
from comon.storage import open_store
from comon.storage.importer import import_session

offline = Path("build-codex/offline")
key = import_session(Path("build-codex/export"), offline)
with open_store(offline) as store:
    print("Session", key, "status at export", store.session_status(key))
    print("Attempts", sum(1 for _ in store.observations(key)))
PY
```

Import accepts only the three named regular files. Both directions allow
up to 2,000,000 records per JSONL file within the size limits above.
CoMon checks versions, file sizes, counts, checksums, session identity,
units, sequences, retries and events while building a private temporary
database. It publishes the offline copy only after all checks pass.

Open only the resulting application-owned directory with `open_store`.
Never point it at a database received from someone else. The offline copy
is read-only through CoMon. A status of `recording` means the export was
taken during recording. Opening the copy starts no probes. The configuration
hash remains available, but `store.configuration(key)` raises `KeyError`
because the original settings were omitted.

## Development

```sh
uv run --locked ruff format --check .
uv run --locked ruff check .
uv run --locked mypy src
uv run --locked pytest -m "not live and not browser"
uv build --wheel --out-dir build-codex
```

### Synthetic transfer checks

The Windows and Linux CI jobs exchange three private synthetic bundles.
`legacy` starts with a schema 1.0 bundle exported by revision `9ed77c0`
before control policies were recorded. Its checksums depend on the exact
file bytes in `tests/fixtures/transfer-9ed77c0/`. The schema 1.1 bundles
`empty` and `selected` cover an explicit empty policy and an interrupted
session with a selected control. Both include selective retention, a
successful retry, a linked skip and an aggregated overflow event.

To repeat the exchange locally, choose a new directory under an existing
parent. The import check re-exports each session, compares both JSONL files
byte for byte and imports the result again.

```sh
uv run --locked python tests/transfer.py export build-codex/transfer
uv run --locked python tests/transfer.py import build-codex/transfer
```

### Recording acceptance checks

To repeat the two simulated days and the real-time commit checks locally, run

```sh
uv run --locked pytest -v tests/test_acceptance.py
uv run --locked pytest -v tests/test_writer.py -k commit
```

The scheduler test puts eight targets under continuous contention. The
recording test runs 24 simulated hours with hourly measurements and retries,
then compares the original SQLite observations with an imported copy.
The short real-time test checks that a second SQLite connection sees new
commits while samples are still arriving.

The wheel requires Pydantic 2.12 or later within major version 2 and psutil
7.2 or later within major version 7. The passive interface reader uses psutil
to read link status and raw byte and error counters on a worker thread.
A down interface or missing counters break the measurement baseline.
The synthetic demo does not call the reader. After installation, run `comon --help` or `comon demo`.
