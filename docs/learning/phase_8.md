# Phase 8 · When can a scheduler safely retry?

A file arrived late and a database response got lost. Should the scheduler
retry both tasks immediately? Read [process boundaries](phase_6.md) and
[transaction recovery](phase_7.md) first. You need a Python context manager,
a shell exit code, the idea of a SQL commit and the distinction between
trade time and receipt time.

## Follow a daily run

A directed acyclic graph (DAG) defines tasks and their dependencies. The
[Airflow file](../../jobs/airflow/marketlake_daily.py) declares four steps.
The scheduler creates work for closed UTC days, including older intervals
because catchup is enabled. A daily interval starting on 1 January closes
at 00:00 on 2 January. It can run months later. One active run and one
executor slot keep this exercise within the single-writer design. The
file lock and PostgreSQL row lock still protect their respective resources.

| Task | Reads | Passes to the next task |
|---|---|---|
| validate | Ready marker, manifest, bytes and both feed clocks | Verified batch digest |
| publish | Pinned input and Spark history | Approved publication ID |
| serve | Approved manifest and PostgreSQL pointer | Reconciled publication ID |
| verify | Lake status, active SQL ID and three view counts | Verified ID in the final record |

Airflow calls its task-to-task message mechanism XCom. Only a short ID
crosses it here. Sending the dataset through scheduler metadata would copy
the data again and couple the database to trade volume. Each task starts
the [application command](../../scripts/daily_task.py) in a separate
Python environment. A nonzero subprocess exit marks that task unsuccessful.
The local Spark master and its workers live only for the publication task.

## Trace the clock by hand

The [fixture](../../scripts/airflow_fixture.py) emits a trade one second
into each minute and a quote at second 31. There are 1,440 minutes and
2,880 input rows per complete day. For a session [start, end), compute
each feed's lag as end minus its latest valid UPSERT event timestamp in
that interval. A timestamp at end belongs to tomorrow. Invalid events and
retractions cannot refresh either feed.

For this continuous synthetic market the lag limit is five minutes.
The final trade at 23:59:01 has lag 59 s. The final quote at 23:59:31 has
lag 29 s. Removing ten quotes moves the last quote to 23:49:31. Now the
lag is 10 × 60 + 29 = 629 s. Taking the latest timestamp across both feeds
would give 59 s and hide this fault. A separate maximum per feed catches it.

Read [freshness](../../src/marketlake/scheduling.py) and the [boundary tests](../../tests/test_scheduling.py).
The scan is linear in records and retains two timestamps beyond the
bounded in-memory manifest. It tests the end of each feed. A complete final
minute cannot establish coverage of the rest of the day. For an illiquid
instrument use its own session calendar and a source heartbeat.

## Lost reply versus stale input

For the first day the demonstration commits a PostgreSQL version and then
raises an exception. The task cannot tell from the failure alone whether
the transaction committed. After the retry delay, Airflow launches another
attempt with the same publication ID. [The publisher](../../src/marketlake/postgres.py)
reads the pointer and verifies the existing rows. It should return
`unchanged` without a new insertion. The reader still sees one version.

On day two the quote check fails before Spark starts. Repeating the same
partial delivery cannot supply the missing quotes. Validation therefore
has zero automatic retries. The exercise retains that input, writes a
complete replacement into a separate digest directory and atomically
moves the ready marker. It requests an Airflow backfill of the failed
interval. Earlier tasks that already received an ID continue reading that
immutable directory. An orchestration backfill schedules a historical
interval. The separate lake backfill command rebuilds affected partitions
from archived sources. They have distinct purposes.

The [verification driver](../../scripts/airflow_drill.py) reads scheduler
states and warehouse rows through separate connections. It checks the
pointer before repair and the parent relationship afterward. The successful
second version should contain 2,880 minute bars, two daily bars and 2,880
quote summaries. A successful process exit alone proves none of these.

## Containers and debugging

Follow the [Dockerfile](../../Dockerfile) and [Compose file](../../compose.yaml).
The image installs the Airflow scheduler separately from the Spark Python
environment. The database service creates separate roles and databases
for task metadata and market data. The exercise uses a private network,
no published ports, generated credentials and synthetic input. A
[host command](../../scripts/compose_check.py) chooses a unique project,
copies the result out and removes its own containers and volumes.

Run the [exercise](../phase-8.md) on a machine with Docker Compose.
Start diagnosis with the first failed task. A stale alert should identify
the day and the lag. If all tasks are waiting, check DAG parsing and API
startup. If publication failed, inspect task stderr and Spark logs. If
the serving pointer differs, compare the parent ID and manifest hash
before retrying. Never make a missing delivery look fresh by changing the
clock. The exercise records alerts in files and logs and sends no messages.

## Read the actual result

Open the [receipt](../results/phase-8-airflow.json). The first five events
belong to day one. The third records the injected failure. In the fourth,
find the matching publication ID and the status `unchanged`. Event six
is the only attempt made against the stale file. The next validation
succeeds because its input has changed. The final three stages then run.
Compare the initial and final version counts before adding the current
view counts. There are 2,880 + 2 + 2,880 = 5,762 current rows. That
number excludes the retained first version. A query over the base
history without an ID filter would count day one twice.

## Exercises and interview checks

1. A quote arrives exactly 300 seconds before close. What about one
   nanosecond earlier?
2. Why is comparing a historical event to today's wall clock misleading?
3. A ready marker moves after validation. Which input should Spark open?
4. Explain how two serving attempts leave one publication.
5. Would a final quote at 23:59:31 prove every instrument has recent data?

Try the [solutions](solutions.md) afterward. For an interview, draw the
two commit boundaries, identify the metadata that survives a retry and
explain why the stale run must remain visible in the evidence.
