# Changelog

## 0.9.2

- Updated dependencies, including fixes for upstream security
  advisories. There are no behaviour changes.

## 0.9.1

- Fixed the cron scheduler spinning in a tight loop, and logging an error
  on every pass, when a stored schedule could no longer be enqueued. The
  broken entry stays due, and the scheduler was retrying it immediately
  rather than waiting. It now waits a second between attempts, so a
  broken entry costs one error log a second until it's fixed or removed,
  and the rest of the schedule carries on around it.
- Cron expressions are parsed more strictly, after an upgrade of the
  cron library. Weekday names (`MON`…`SUN`) are now only accepted in the
  day-of-week field, and month names (`JAN`…`DEC`) only in the month
  field: `0 0 * * jan` used to run on Mondays, and is now rejected. A
  bare `L` in the day-of-week field, which never matched anything, is
  rejected too. `SUN-SUN` now means Sundays only, rather than every day.
  Installing a schedule that uses any of these now fails with a `400`,
  and one already stored by an earlier version is logged and skipped, as
  described above.

## 0.9.0

This is the web UI release. Zizq now comes with a web UI for watching
and managing your queues live in a browser, built into the `zizq`
executable and served by the admin API, so there's nothing extra to
install or run. `zizq top` also has feature parity, with failure
details, a layout that suits wider terminals, and a detail panel you
can scroll.

### The web UI

Open the admin API's address in a browser: by default
<http://127.0.0.1:8901/>. It's available on every tier.

- The In-Flight, Ready and Scheduled lists update as jobs move through
  them, at any length. A depth bar beside each list shows where you are
  in it, and can be dragged to move through it quickly.
- At the end of a list, the view follows new jobs as they arrive. Freeze
  the lists to hold them still while you look at something.
- Find jobs by type, queue or both, moving forwards and backwards
  through the matches.
- Selecting a job shows its attributes, its payload, and its failures,
  newest first, each with its message and backtrace. Older failures can
  be loaded a page at a time.
- Delete a job from its details, after confirming.
- The keyboard shortcuts largely follow `zizq top`'s, and it works on
  phones and tablets, with touch scrolling.
- It's served compressed from inside the `zizq` executable, and uses
  the same admin API connection as `zizq top`, so the admin API's TLS
  and mutual TLS settings apply to it too. With mutual TLS, your browser
  needs the client certificate to connect. `--no-admin` turns it off
  along with the rest of the admin API.

### `zizq top`

- The detail panel (`i`) now shows a job's failures beside its
  attributes and payload: the newest with its whole message and
  backtrace, and older ones a line each.
- On terminals at least 171 columns wide, the detail panel sits beside
  the job list, at full height, instead of below it.
- Press Enter to move into the detail panel, and Enter or Esc to move
  back to the list. While the panel has focus the movement keys scroll
  it, and it shows everything: the whole payload, and every failure in
  full, loading older ones as you reach the end. Headings are green in
  whichever of the two has focus.
- The panel gives the payload more room when it doesn't have focus, and
  says when something has been cut short.
- Deleting a job (`D`) asks for confirmation at the foot of the detail
  panel, under the job being deleted, opening the panel if it's closed.
- `zizq top` now shows every job on the free tier. Without a Pro
  licence it used to show only the first 10 jobs in each list.

### Other changes

- The admin API now refuses requests made by web pages served from
  anywhere other than the admin API itself. Before, any website you
  visited could use your browser to read jobs from a server on
  `localhost` or your network, or to delete them. Web pages may reach the
  admin API through `localhost` or an IP address. To use a host name,
  list it with the new `--admin-allowed-hosts` flag
  (`ZIZQ_ADMIN_ALLOWED_HOSTS`). Clients that are not browsers, such as
  `zizq top`, are unaffected.
- The admin API's WebSocket can now fetch a single job in full, with its
  most recent failures (`get_job`), and page back through older failures
  (`get_errors`). These are what the web UI and `zizq top` use for their
  detail panels.
- Release archives now include `LICENSE` and `THIRD_PARTY_LICENSES`
  beside the `zizq` executable, and the Docker images carry them in
  `/usr/share/licenses/zizq/`. `THIRD_PARTY_LICENSES` holds the
  licences of third-party software bundled in Zizq, which for now is the
  JavaScript the admin web UI is built with.
- The `zizq` executable in the Docker images is now owned by root. It
  took its owner from the user that built the release archive instead,
  which wasn't any user in the image.
- Fixed paging through a job's errors newest first.
  `GET /jobs/{id}/errors?order=desc` returned the newest errors again on
  every page after the first, instead of moving on to older ones. The
  `prev` link of every page was wrong in the same way, in either order.

## 0.8.1

- Enqueueing is up to 24% faster, and draining and mixed workloads about
  7-8% faster. The writer now commits enqueues, takes and
  acknowledgements as plain write batches, rather than transactions, which
  write every change twice: once into the transaction, and again when it
  is committed. Since the writer is the only thing that writes, a
  transaction's isolation is usually unnecessary overhead. Writes that
  need more, such as those touching budgets or cron schedules, still use a
  transaction. In benchmarks against 0.8.0 on an 8-core arm64 machine,
  enqueueing with no workers running went from about 165K/sec to 205K/sec,
  draining with 8 workers by 7%, and draining while jobs were enqueued
  by 8%, with each run finishing 6-10% faster.

## 0.8.0

This release changes how the server writes to its database. Every write
(enqueues, workers taking and acknowledging jobs, and everything else)
now goes through a single writer, which applies whatever is waiting in
one shared transaction. Before, each request competed for the database's
write lock and held it for as long as its own write took, so one large
enqueue could stall every worker waiting for a job. Now the writer
decides the order, and puts workers first, so queues keep draining while
producers are busy. The main difference you may notice is that
enqueueing is paced to the rate workers drain while they're busy. The
details are below.

- Completing a job, or failing it for the last time with no retention,
  no longer deletes the job's record twice. That redundant delete was
  done while holding the write lock that every take and enqueue waits
  for, and removing it cut the locked time per completed job by about
  13%.
- Fixed workers sitting idle while jobs were waiting. Each newly ready
  job woke only one of the waiting workers, so when a burst of enqueues
  ended while workers were keeping up, most of them could stay asleep,
  leaving a backlog to the few that happened to still be busy. In
  benchmarks with 8 workers, only one was still taking jobs once
  enqueueing stopped, and the backlog drained 5× slower than it should.
  Idle workers with spare capacity now check for waiting jobs every
  100ms.
- Workers keep taking jobs while large batches are being enqueued.
  Workers' takes and acknowledgements go into each transaction first,
  and enqueues fill the room left under a new `--write-batch-max-jobs`
  option (`ZIZQ_WRITE_BATCH_MAX_JOBS`, default 200). When draining alone
  fills a transaction, enqueues wait for the next one, but never two in
  a row, so producers always progress. A single enqueue request is never
  split, so enqueues stay all-or-nothing. `0` removes the limit. The
  writer also starts on the next transaction while the last is still
  being made durable.

  In benchmarks against 0.7.5 on an 8-core arm64 machine, with 8
  workers draining while jobs were enqueued, jobs were drained 53%
  faster with 1,000-job batches, and 2.8× faster with 200-job batches,
  and runs finished up to 18% sooner. In exchange, enqueueing is slowed
  while workers are still waiting on jobs, because producers now wait
  their turn behind them: by 10% with 1,000-job batches, and by half with
  200-job batches, where enqueueing and draining now move more or less in
  lockstop. With no workers running, enqueueing was 26-28% faster. Draining
  with nothing being simultaneously enqueued was 9% faster with 8 workers,
  but marginally (5%) slower with only 2 workers.

## 0.7.5

- Jobs queued to run use about 40% less memory. The in-memory indexes of
  ready, scheduled and in-flight jobs now hold job IDs as 16-byte
  integers rather than strings, and every ready job on a queue shares
  one copy of the queue's name, so a queued job no longer incurs a heap
  allocation for IDs or queue names. Across a backlog of 5 million ready
  memory jobs peaked at 875 MiB, down from 1,298 MiB, with throughput
  unchanged. Job IDs are unchanged in the API and on disk.
- Fixed a slow memory leak with many dynamically named queues. The ready
  index kept an entry for every queue name it had ever seen, for the
  life of the process. A queue's entry is now freed once its last ready
  job is taken.

## 0.7.4

- The Linux release binaries now use the mimalloc allocator in place of
  musl's own, which is slow under multi-threaded load. In benchmarks on
  arm64 this raised enqueue throughput by about 70% and drain
  throughput by about 45%, using less CPU per job, and memory is
  returned to the operating system more readily after a backlog
  drains.
- The macOS release binaries also use mimalloc. Throughput is unchanged,
  but peak memory with a backlog of 5 million jobs fell by about 28%,
  as the system allocator held on to memory freed while the backlog
  drained. Windows binaries are unchanged.

## 0.7.3

- `ZIZQ_PORT` and `ZIZQ_ADMIN_PORT` are now ignored, with a warning,
  when they do not hold a port number, rather than failing startup.
  Kubernetes injects `ZIZQ_PORT=tcp://<ip>:<port>` into every pod in
  a namespace containing a Service named `zizq` (and
  `ZIZQ_ADMIN_PORT` for one named `zizq-admin`), which previously
  stopped the server starting. The warning recommends setting
  `enableServiceLinks: false` in the pod spec. An invalid `--port` or
  `--admin-port` on the command line is still an error.
- Fixed `--root-dir` and `--license-key` being rejected when no
  subcommand is given (`zizq --root-dir /var/lib/zizq` failed with
  "unexpected argument"), even though `serve` is the default. They
  previously worked only as environment variables or after an explicit
  `serve`.

## 0.7.2

- Jobs held by a worker whose host vanishes without closing its
  connection (power loss, kernel panic, network partition) are now
  returned to the queue within about 30 seconds, rather than the ~15
  minutes Linux takes by default to give up on unacknowledged data.
  This is the new `--tcp-user-timeout` option (`ZIZQ_TCP_USER_TIMEOUT`),
  which sets `TCP_USER_TIMEOUT` on Linux, `TCP_MAXRT` on Windows and
  `TCP_RXT_CONNDROPTIME` on macOS (both rounded up to whole seconds)
  on every accepted connection. `0` restores the operating system
  default.
- Fixed `fsync` commit mode on Windows. Every commit made in that mode
  (`--default-commit-mode fsync` or `--enqueue-commit-mode fsync`)
  failed with "Access is denied", because the journal was synced
  through a read-only handle, which Windows does not allow. The
  default `buffered` mode was unaffected.

## 0.7.1

- Fixed a cron scheduling pass aborting on its first failing entry
  instead of skipping it. An entry that cannot be promoted stays due,
  so a single broken entry starved every other due entry on every
  subsequent tick, rather than just itself. Failures are now logged
  per entry and the pass continues.

- Updated **tokio** from 1.50 to 1.53.1. This is a candidate fix for a
  crash observed in production on 0.6.1, where a long-lived
  `/jobs/take` connection reconnected every ~262 seconds for days
  before the server aborted inside tokio's intrusive linked list.
  262.144s is exactly the wrap interval of level 2 of tokio's timer
  wheel — the level a client's 30-second stream idle timeout occupies,
  and the only point at which such a timer is physically moved between
  wheel lists. 1.53 rewrote the timer entry's lazy-registration state and
  fixed several timer cancellation and insertion races.

  The link between the reconnect cadence and the abort is
  circumstantial rather than proven, and neither symptom has been
  reproduced outside production. If you have seen either, please give
  this release a try.

- Updated **croner** to 4.0, which corrects occurrence ordering across
  daylight-saving transitions and backward searches through a DST gap.
  Also updated **fjall** to 3.1.10, **rcgen** to 0.14.10 and
  **tokio-rustls** to 0.26.5.

## 0.7.0

- Added **budgets**, server-side concurrency control and rate limiting.
  A budget is a named token bucket that jobs draw from; a job whose
  budgets have no capacity waits until they replenish. Workers are
  unaware of any of it — a throttled job looks like any other when it
  finally arrives.

  Two strategies, covering the two things people mean by "rate limit":

  - `time_based` refills the whole allocation every `duration_ms`, as a
    continuous drip rather than in fixed windows. Accrual is computed
    lazily from elapsed time, so an idle budget costs nothing.
  - `while_in_flight` returns a token when the job leaves the in-flight
    state, by acknowledgement, failure, deletion or worker disconnect.
    This is a concurrency limit, of which a mutex is the `allocation: 1`
    case.

  See https://zizq.io/docs/api/rate-limiting.html for full details.

- Added a **group-level cron timezone**. `PUT /crons/{group}` and
  `PATCH /crons/{group}` now accept a `timezone` field alongside
  `paused`, and it is returned on every cron group response. Entries
  that do not name a timezone of their own are evaluated in the
  group's; entries that do are unaffected. Without either, entries
  continue to run in the server's local timezone, so existing
  schedules are unchanged. Previously a client wanting one timezone
  for a whole schedule had to copy it onto every entry, which did not
  survive a read-back as a group-level fact.

  `PATCH /crons/{group}` follows JSON merge patch semantics for this:
  an absent field is left alone, and `"timezone": null` clears the
  group's timezone. `paused` is now optional there for the same
  reason — a patch may change only the timezone. Because
  `PUT /crons/{group}` replaces a group in full, omitting `timezone`
  on a `PUT` clears it.

  Changing a group's timezone reschedules every entry that inherits
  it, rather than leaving the old firing times in place until each
  entry next fires.

- Fixed cron entries keeping a stale `next_enqueue_at` when only their
  `timezone` changed. `PUT /crons/{group}` and
  `PUT /crons/{group}/entries/{entry}` preserve scheduling state when
  an entry is unchanged, but compared expressions alone — so moving an
  entry between timezones left it firing at the old wall-clock time
  until its next occurrence passed. The comparison now covers the
  effective timezone as well.

## 0.6.1

- Fixed a units error in the retry backoff formula where the
  `attempts^exponent` term was treated as milliseconds instead of
  seconds. With the shipped defaults this silently shortened the
  total retry window from the intended ~25 days to under 4 hours,
  so a transient production incident could exhaust all retries
  within a single outage rather than spanning multiple days. Added
  a pinning test that asserts the total retry window with the
  default configuration stays within a 24-26 day band, so a future
  regression on the same axis is caught in CI.

## 0.6.0

- Added **batched jobs** (Pro): a new `batch` field on enqueue
  requests that accumulates multiple enqueues into a single pending
  job's payload. Callers supply `batch.key` (identifies the batch),
  `batch.when` (a jq predicate deciding whether to fold), and
  `batch.fold` (a jq reducer producing the merged payload). Both
  expressions run with `$existing` bound to the current pending
  payload and `$new` bound to the incoming one. When `when` returns
  truthy the payloads are merged in place at a fresh payload key
  (preserving FIFO position); when falsy the existing batch seals
  and a new pending job takes over. Once claimed, a batched job is
  a normal job — workers see one merged payload and ack once.
  Suited to downstream services that accept batched calls (APNs
  push, SES bulk send, etc.) but whose callers enqueue one unit at
  a time. The first enqueue's `when`/`fold` are stored on the job
  and win for the whole batch — follow-up enqueues supply payload
  against the existing config until seal. Enqueue responses gain a
  `folded: true | false` field, symmetric with `duplicate`.
  Combining `unique_key` and `batch` on a single enqueue is a 400.
  Cron entries may carry a `batch` config; the fold logic runs at
  fire time. Job reads (`GET /jobs`, `GET /jobs/{id}`, enqueue
  responses) include the stored `batch` config so callers can
  inspect exactly what `when`/`fold` the batch is running against.
  Scheduled batched enqueues (`ready_at > now`) opt out of the fold
  path — they persist as normal scheduled jobs with `batch`
  metadata for observability, but no fold happens across a
  `ready_at` boundary in either direction. Fold semantics remain
  strictly immediate-Ready <-> immediate-Ready.

## 0.5.1

- Added `/` search to `zizq top`. Two labeled fields — Type and Queue
  — with `Tab` to switch between them. Each field supports the standard
  editing keys (Left/Right, Home/End, Delete, Backspace) via the
  `tui-input` crate. `n` steps to the next match, `N` to the previous,
  Esc unpins. Comma- or space-separate multiple values in a field to
  OR them. Values match as substrings (`audit` matches `audit.create`,
  `payment.audit`); the two fields AND together. Reopening `/` while
  a search is active prefills the current query. `/` and `n`/`N` walk
  forward from the cursor's current row rather than restarting at the
  top of the list — `g` then `n` searches from the beginning.
- Reworked list navigation in `zizq top` around an anchor-based
  subscription model. The client only holds a buffer of rows around
  the cursor and requests more as you scroll; the cursor is
  identified by job id when tracking a search match (so it stays on
  the same row through queue churn), and by depth when free-scrolling
  (so the viewport row you're on stays stable while items shift
  underneath). Scrolling past the loaded edge stops at the edge and
  waits for a prefetch instead of blanking the viewport. Prefetch
  subscribes are rate-limited to at most one per 100 ms per tab so
  a held arrow key or `JobChanged` burst doesn't spam the server.
- Reformatted the `zizq top` help bar in htop's key-and-label style
  (no space between key and label; color contrast marks the boundary)
  and added a `/Find` entry.
- Added an in-memory `InFlightIndex` to the store, mirroring the
  existing `ReadyIndex` and `ScheduledIndex`. Powers the in-flight
  view in the admin API without walking the LSM tree.

## 0.5.0

- Added `priority`, `ready_at`, and `attempts` range filters to
  `GET /jobs`, `GET /jobs/count`, `DELETE /jobs`, and `PATCH /jobs`.
  Each accepts four shapes — `N` (single value), `A..B` (bounded),
  `..B` (unbounded lower), and `A..` (unbounded upper) — with inclusive
  bounds on both ends. The lower bound must not exceed the upper bound
  or the request is rejected with 400. Examples:
  `?priority=100..200`, `?ready_at=..1735689600000`,
  `?attempts=1..` (anything that has failed at least once). Range
  parameters compose with `status`, `queue`, `type`, `id`, and the jq
  `filter` via intersection, and are preserved across paginated
  responses. There are no dedicated indexes for these fields: the
  scan applies them as a post-hydration check after the
  status/queue/type/id intersection narrows the candidate set, so for
  efficient narrowing on large stores combine each range with at least
  one indexed filter.

## 0.4.2

- Fixed `DELETE /jobs/{id}`: the 204 No Content response was
  accidentally including a serialized empty-body payload (JSON `null`
  or its msgpack equivalent). HTTP/1.1 clients silently tolerated the
  spec violation and ignored the body, but HTTP/2 strictly enforces
  RFC 7230 § 3.3.3's "204 MUST NOT have a body" — any DATA frame
  after a 204 HEADERS frame triggers `NGHTTP2_PROTOCOL_ERROR` and
  closes the stream. Only affected clients negotiating h2 (TLS or
  h2c); h1.1 clients were unaffected. Other 204 sites in the codebase
  were already correct.
- Added server-side opportunistic batching for enqueue requests.
  Singular `enqueue` and bulk `enqueue_bulk` now route through one
  shared channel; a dedicated background thread coalesces whatever
  arrived at fjall-mutex-acquire time into a single write
  transaction. Atomicity is preserved at the commit boundary — a
  bulk's all-or-nothing contract still holds because the coalesced
  commit succeeds or fails as a unit. Op-count bounded via
  `--enqueue-batch-size` (`ZIZQ_ENQUEUE_BATCH_SIZE`, default 1000); a
  bulk request counts as one op regardless of job count. The win
  materializes when many independent client processes are enqueueing
  concurrently — local single-client benchmarks see no measurable
  difference, neither helps nor hurts.
- Added server-side opportunistic batching for completion (ack)
  requests, same shape as the enqueue batcher. Composes with the
  per-worker `AckProcessor`-style batching that clients already do:
  the client batcher reduces HTTP framing per-request; the server
  batcher reduces `tx.commit()` cost when many independent workers
  ack concurrently. Configurable via `--complete-batch-size`
  (`ZIZQ_COMPLETE_BATCH_SIZE`, default 1000).

## 0.4.1

- Internal refactoring of the `zizq top` code structure
- Lots of dependency version bumps

## 0.4.0

- Force a full LSM compaction after large bulk deletes and bulk patches to
  reclaim tombstone space that leveled compaction would otherwise leave in
  upper levels on quiet databases. Threshold is configurable via
  `ZIZQ_AUTO_COMPACT_THRESHOLD` (default 10000, set to 0 to disable).
- Added `POST /compact` admin endpoint to trigger a full compaction on
  demand. Returns 204 No Content on success.
- Added `zizq compact` CLI subcommand that calls the admin endpoint.
- Added `DELETE /crons` to wipe every cron group in one call (Pro).
- Added `POST /reset` to wipe every cron group and every job in a single
  request. Returns 204 No Content. Useful for testing.
- Press `p` in `zizq top` to pause/resume the live job lists. Header totals
  keep updating; the job rows freeze where they were so you can scroll
  through them without the view shifting under your cursor. Navigation
  keys (`j`/`k`/`g`/`G`/PgUp/PgDn) clamp to the frozen buffer rather than
  the server-side total. Detail toggle is disabled while paused. A "Resume
  to scroll further" hint appears at the buffer edges.
- Fixed `zizq top`: pressing `G` (go to end) on a live, churning list could
  leave the view blank because the in-flight Subscribe response landed with
  an offset that no longer covered the cursor. The TUI now requeues a
  Subscribe when a stale snapshot leaves the cursor outside the buffer.
- Fixed admin WebSocket: when the store-event broadcast lagged (e.g. during
  a large bulk enqueue), the server resynced by re-seeding the connection
  with default subscriptions and `detail = false`, silently demoting the
  client's prior `SetDetailLevel{detail: true}`. The resync now preserves
  the connection's detail flag and subscription windows so payloads keep
  flowing across all tabs in `zizq top`.
- Press `D` (Shift+d) on a row in `zizq top` to delete a job. A `[y/N]`
  confirmation prompt replaces the help bar; `y` confirms, `n`/Esc/`q`
  cancel. New `delete_job` message type on the admin WebSocket protocol.
- Fixed `GET /jobs/take`: the heartbeat used `send().await`, which would
  block when the response body's `mpsc(1)` buffer was full. That parked
  the take loop's `select!`, swallowing any subsequent `tx.closed()`
  notification. The result was orphaned in-flight jobs that never got
  requeued when a worker was killed. Heartbeats now use `try_send`, which
  treats a full buffer as "the previous heartbeat is still in flight,
  skip this tick" and keeps the disconnect path live.
- Fixed `GET /jobs/take`: when a worker disconnected partway through a
  prefetched batch, only the jobs that had been dispatched so far were
  tracked in the local in-flight set and requeued on cleanup. The tail
  of the batch was already InFlight on disk (committed by
  `take_next_n_jobs`) and had bumped the in-flight counter, but was
  never seen by cleanup — leaving those jobs stranded InFlight forever
  and the counter drifting above the actual on-disk count. The handler
  now records the entire batch in the in-flight set before dispatching,
  so cleanup requeues every job in the batch.
- Fixed admin WebSocket: when a job was requeued (worker disconnect
  cleanup), the `JobCreated` event was treated only as "new ready job"
  — the handler diffed the ready/scheduled windows but never evicted
  the id from `in_flight_ids`. `zizq top` therefore kept showing
  stale rows in the in-flight tab even though the header total had
  dropped to zero. `JobCreated` now removes the id from the connection's
  in-flight set if it was there, so the next `diff_in_flight` emits an
  `in_flight_removed` event.

## 0.3.1

- Improved key bindings in `zizq top` (g, G, Home, End, ^C, ^Z)
- Press `i` in `zizq top` to see job detail

## 0.3.0

- Add Cron scheduling support (Pro) with multiple cron "groups"

## 0.2.1

- Internal Store refactors around enqueue and bulk enqueue


## 0.2.0

- Added `GET /jobs/count` (with filter params)

## 0.1.1

- Internal Store refactors (mostly around group commit)
- Restructured API internals — some log prefixes will have changed

## 0.1.0

- Initial release
- Persistent job queue with underlying LSM storage
- HTTP/1.1 and HTTP/2 API
- Streaming job dequeueing (NDJSON + MessagePack)
- Prioritised queues with FIFO ordering within same priority
- Configurable retry with exponential backoff
- Job retention polcies and automatic purging
- Unique job enqueues (Pro)
- Mutual TLS authentication (Pro)
- Interactive live queue viewer (`zizq top`)
- TLS certificate generation util (`zizq tls`)
- Online backup and restore (`zizq backup` and `zizq restore`)
- Bulk enqueue, delete, and update operations
- jq-based payload filtering for bulk operations
