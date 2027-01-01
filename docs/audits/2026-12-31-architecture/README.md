# Architecture audit of 2026-12-31, and what was done about it

An audit of commit `0af86bf` listed 47 findings. Each was checked again on `main` at `2f9dc76`, by reading the code and
by running the audit's own probes, and then fixed with a regression test.

- **45 were valid as written.** Two, R19 and R21, were partly fixed on `main` already. None was wrong.
- **All 47 are addressed.** Two stop short of what the audit asked for: R11 (two SQL tables still have no history) and
  R46 (the small desktop build was only tried on Linux).
- **Eight defects outside the list** were fixed as well. Two came from the audit's probes, one from the work itself, four
  from a review of all fixes together and one, X8, from repeating the tests on a busy machine. X8 is the worst of them:
  a cluster could lose batches that it had acknowledged.

| File | What it holds |
|---|---|
| [findings.csv](findings.csv) | The audit's table, with verdict, status, change, commit and tests for each finding |
| [testing.md](testing.md) | What was run, on what, with which result, and what was not run |
| [package/](package/README.md) | The audit as it was delivered: [report](package/REVIEW.md), probes, logs and the script that replays them |

Every fix is a commit of its own whose title starts with the number of the finding: `git log --grep '^R04:'`.

## Findings

| | Priority | Finding | What changed | What remains |
|---|---|---|---|---|
| R01 | Hold | Concurrent queries can return a different run | Every SQL query has a catalog list of its own. Runtime, memory pool and slots stay shared. | – |
| R02 | Hold | An acknowledged batch can prevent restart | A batch is measured as the frame it is logged as before it gets a revision, and refused with 413 if replay would refuse it. Stores that are stuck today start again. | Two of the audit's upgrade probes send such a batch in their setup and stop there. |
| R03 | Hold | Sample generation can delete genuine training data | A sample run is recorded as one when it is made, and stops being one with the first change somebody makes. Seeding replaces recorded samples only. | Samples made by earlier versions are not recognised; seeding over them is refused. |
| R04 | Hold | Compaction can discard a fork’s pinned value | The transaction that publishes a merge checks the fork pins again. A hidden run keeps its pin while a visible run descends from it. | Deleting a run or attempt that a visible fork still reads is now a 409. |
| R05 | Hold | A partial restore can reset a known file store | Only a directory without any trace of a store counts as new. An incomplete one is refused and left as it was. | – |
| R06 | High | Interior damage is mistaken for a torn suffix | A bad frame with intact data behind it is damage and stops the start. Only a tail that a crash can leave is cut. | If a power loss keeps later pages of a group but not earlier ones, that counts as damage too. |
| R07 | High | A conditional patch can erase another replica’s edit | A patch is merged and its version checked in one turn of the catalog, against the newest record. | – |
| R08 | High | Restarts and nested forks change historical rows | The boundary of a restart without a resume step comes from the first sample each snapshot shows. A nested fork inherits up to the lowest cut on its way. | – |
| R09 | High | Historical metric metadata includes future samples | Metrics, writers, counts and ends are those that the snapshot and the lineage show. | State, config and host metadata of a run have no history. |
| R10 | High | Cache hits bypass expiry and writer changes | Retention is checked before any cache, and the names of writers are part of every key. | – |
| R11 | High | A pinned join can mix different versions | The snapshot of every SQL query is checked. Answers name the tables that do not follow it. | `runs` and `rollouts` still keep no history, which needs a new catalog format. The audit's probe asks for it and fails. |
| R12 | High | Stopping during a seal can publish rows twice | A repeated seal commits the segments of the interrupted one again instead of writing new ones. | A seal that is stopped while it writes leaves files for `trk gc`, as before. |
| R13 | High | A trace-only store accepts the wrong bucket | The database records the bucket a cluster was first started with, and every later start needs its marker. `trk store check` reads profiles and rollouts. | These files have no checksum, so the check cannot find every changed value. |
| R14 | High | Peer reads can block unrelated writes | A node drops the unsealed rows of runs it does not own before it refuses a write. | – |
| R15 | High | Polling can prevent idle lease handoff | Unsealed revisions age from their arrival, not from the last read. | An idle run moves on once its last batches are sealed, by default after five minutes. The guide said one. |
| R16 | High | Latest values can regress after a seal | The newest visible value of each metric is kept by the rule queries use, and cleared when a rewind hides it. | – |
| R17 | High | Diagnostic caps silently become totals | Totals are counted over everything. Lists that are cut off say so. | Counts stored before this stay at the old cap until the run is sealed again. `/runs/columns` still pages by offset. |
| R18 | High | Routing mixes histograms with expert counts | A metric says whether it holds routing counts or a histogram, by the schema it was logged with. | – |
| R19 | High | Checkpoint lookup can reverse a verdict | The screen and the MCP tool score a checkpoint with one shared query: the newest sample, then the lowest writer. | Main had fixed the clipped bucket and the summary fallback already. |
| R20 | High | Optimization direction and drift can be wrong | The registered goal decides, the name only without one. Every column is compared with the baseline alone. | Registering a metric again with another goal is still ignored. |
| R21 | High | Pinned links and copied calls select other data | Each column of the matrix holds its snapshot, in its requests and in links. | Main had fixed the copied MCP call already; it has a regression test now. |
| R22 | High | Compare can present contradictory operands | A, B and the difference come from one aligned sample, and interpolation is marked. | – |
| R23 | High | Valid windows and layout changes can panic | Empty windows and low plots are drawn with a note instead of a panic. | – |
| R24 | High | Live and pinned views can display the wrong attempt | A pinned run is described as of its pin, and its axis ends there. After a restart, curves are replaced and not merged. | – |
| R25 | High | Late responses can replace a cached selection | An answer is filed only if the screen still asks for it. | – |
| R26 | High | Rollouts can show another run’s completion | Episodes and transcripts are kept by run and by upload. | – |
| R27 | High | Distinct external names can mutate the same run | The exact external name is kept with the project and the run. Another name for the same slug is refused. | The second name is refused and does not get a run of its own, which one probe of the audit asks for. |
| R28 | High | Resume and startup retry cross attempt boundaries | The resume offset is that of the newest attempt with lines. A startup that is sent again joins the empty attempt. | After the first line, a retry cannot be told from a new process: the client sends no id. |
| R29 | Medium | Sparse scans defeat byte estimates | A scan reads a bounded number of rows at a time and is charged for those it returns, live and sealed alike. Merging, tiles and sums visit only places that hold samples. | Where the total is not known in advance, a scan fails after its first batches instead of before. |
| R30 | Medium | Arrow memory accounting errs in opposite directions | Answers are measured and kept by their own rows, not by the buffers behind them. | – |
| R31 | Medium | Input work escapes query time and concurrency limits | One deadline covers waiting, loading and running. Only rollout files of the steps asked for are read. | Conditions on columns other than `step` still read every file. |
| R32 | Medium | A failed recount leaves published summaries stale | Counts that failed stay marked as due until they succeed, also across restarts. | Counts that were stale before the upgrade are not marked; the next seal corrects them. |
| R33 | Medium | Two rotation failures can hide a subsequent commit | The next journal is complete on disk before `CURRENT` names it. | While `CURRENT` cannot be replaced, changes to the catalog are refused. |
| R34 | Medium | A cloned writer can outlive its directory lock | The directory lock belongs to the catalog and goes with its last handle. | – |
| R35 | Medium | Server stop can succeed before the last request finishes | A stop ends open connections after the drain and reports that it cut them off. | `trk serve` exits with 1 in that case. |
| R36 | Medium | Store and client filters select different runs | Short column names and the order of states are defined once, in `trk-core`. | – |
| R37 | Medium | Slowest rank can mean most work instead of longest wait | Ranks are compared by elapsed time. Work keeps a label of its own. | Profiles stored earlier rank by work and say so. |
| R38 | Medium | JSON, TSV and the SQL grid can silently alter results | Repeated names get a suffix in JSON, TSV keeps every row, and the grid looks at all rows before it rounds. | – |
| R39 | Medium | Refresh depends on cached state and response speed | Idle runs are looked at every 30 s on every screen, and the throttle counts from the last question. | – |
| R40 | Medium | Panel selection and keyboard actions take inconsistent paths | The tree, the palette and links open a metric where it is drawn. Enter presses the focused button. | – |
| R41 | Medium | Answer trimming can lose the row and exceed its budget | Answers are trimmed by serialized bytes, and one row always stays. | A single row of very many numbers can still exceed the budget. |
| R42 | Medium | Sample routing assumes contiguous metric IDs | The seeder uses the id of each metric's name. | – |
| R43 | Medium | The benchmark can save an invalid workload | A benchmark snapshot is saved only if it measured the intended workload. | The GPU verifier was stubbed in the runs that checked this. |
| R44 | Medium | Deployment smoke checks can miss broken segment storage | The example seals, reads its samples back from the segment and compares them. CI does so after a restart. | The Kubernetes commands in the guide were not run. |
| R45 | Medium | Parity assertions can overlook real row differences | Answers are compared by value, and the conformance suite asks again after a clean start and after a crash. | – |
| R46 | Plan | Native HTTP clients inherit the storage stack | `--no-default-features` builds a desktop app that reads from a server only: 320 crates instead of 628. | Built and linted on Linux. Windows was type-checked only, and macOS was not tried. |
| R47 | Plan | Renderer keys grow with selections | Curve buffers are kept by the place they are drawn in, so their number is bounded. | Checked by counting keys, not on a physical GPU. |

Also fixed, and listed in `findings.csv` as X1 to X8:

- An MCP hint dropped the project after a mistyped run name.
- NaN and infinity came back as `null` from a run's summary through the logging adapter.
- Bytes of deleted attempts stayed on the count of live memory.
- A node of a cluster could publish a run's rows twice if a write to the log failed during a seal.
- A fork made through another node could be read, and cached, without the newest rows it inherits.
- The runs table went on to count the spikes and NaNs of a deleted attempt.
- A file was accepted for a sample run that another node had just replaced.
- In a cluster, a request that was cancelled while it started a transaction left that transaction open on a pooled
  connection. Batches that came after it were acknowledged but not committed, so other nodes did not see them and a
  crash would have lost them. sqlx 0.8 does not roll back in that case; `main` has the same fault.

## What behaves differently now

Most fixes change only answers that were wrong. These are visible to people who run or script `trk`.

**Starting a store**

- A store that is incomplete, or whose log is damaged in the middle, refuses to start and says what is wrong. Nothing on
  disk is changed. Before, it started with what it could read (R05, R06).
- A cluster starts only with the bucket it was first started with (R13).
- Opening a directory again in the same process fails until every handle of the previous store is gone (R34).
- Postgres catalogs get migrations 3 to 5 with the first writable start. An older `trk` then refuses them.
- A file journal written from now on can hold an entry that older versions cannot read (R03).

**Writing**

- A batch whose log entry would exceed 16 MiB is refused with 413. It used to be acknowledged and then stopped the next
  start (R02).
- Deleting a run or an attempt is refused with 409 while a visible fork reads it through a hidden run (R04).
- Seeding refuses a project that holds anything but unchanged samples. Samples of earlier versions are not recognised, so
  seed into an empty store (R03).
- Two external names that lead to one project or run are refused instead of mixed (R27).
- `trk serve` exits with status 1 if a stop had to cut off a request (R35).

**Reading**

- An expired snapshot is always 410, also where its answer was cached (R10).
- The SQL table `anomalies` is complete or refused, above 500,000 rows (R17). JSON rows name a repeated column `name_2`
  (R38). Answers list tables that do not follow the snapshot in `live_tables` and `x-trk-live-tables` (R11).
- Loading tables counts towards the deadline of a query (R31).
- The slowest rank is the one that took longest. Profiles stored earlier still rank by work and say so (R37).
- A benchmark whose newest sample is NaN counts as missing. Held-out suites can be `unverified` (R19, R20).
- Links to the evaluation matrix can hold a snapshot for each run: `snaps=2,,7` (R21).
