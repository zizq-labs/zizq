// Copyright (c) 2026 Chris Corbyn <chris@zizq.io>
// Licensed under the Business Source License 1.1. See LICENSE file for details.

//! Background cron scheduler that enqueues jobs from cron entries.
//!
//! Sleeps until the next due cron entry, waking early if a
//! `CronScheduleChanged` event arrives (which might have an earlier
//! `next_enqueue_at`). When entries are due, enqueues their jobs
//! and advances `next_enqueue_at` to the next occurrence.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{broadcast, watch};

use crate::license::Feature;
use crate::state::AppState;
use crate::store::{Store, StoreEvent};

/// How long to wait before another pass after one that failed or had to
/// skip an entry. An entry that cannot be promoted stays due, so without
/// a pause the next pass would start immediately and fail the same way.
const RETRY_BACKOFF: Duration = Duration::from_secs(1);

/// Run the cron scheduler loop until the shutdown signal is received.
///
/// The license is checked before promoting each batch of due entries.
/// When the license does not include `Feature::CronScheduling`, the
/// scheduler sleeps without enqueuing jobs until a schedule change
/// event arrives (which may indicate a license rotation).
pub async fn run(state: Arc<AppState>, clock: impl Fn() -> u64, mut shutdown: watch::Receiver<()>) {
    let store = &state.store;
    let mut event_rx = store.subscribe();

    loop {
        let now = clock();

        // Check license — if cron scheduling is not available, sleep
        // until a schedule change event (which may indicate a license
        // rotation has occurred).
        let licensed = state
            .license
            .read()
            .unwrap()
            .require(now, Feature::CronScheduling)
            .is_ok();

        if !licensed {
            // License not valid — wait briefly and re-check. The license
            // may be rotated at any moment via the file watcher.
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = shutdown.changed() => {
                    tracing::debug!("cron scheduler stopped");
                    return;
                }
            }
            continue;
        }

        // Peek at the in-memory cron index for the next due entry.
        let next_due = store.cron_next_due_at();

        // Process any entries that are due now.
        if let Some(due_at) = next_due {
            if due_at <= now {
                let back_off = match process_due_entries(&store, &clock).await {
                    Ok(skipped) => skipped > 0,
                    Err(e) => {
                        tracing::error!(%e, "cron scheduler: error processing due entries");
                        true
                    }
                };
                if back_off {
                    tokio::select! {
                        _ = tokio::time::sleep(RETRY_BACKOFF) => {}
                        _ = shutdown.changed() => break,
                    }
                }
                // Loop to check for more due entries.
                continue;
            }
        }

        // Sleep until the next due entry, or indefinitely if there are none.
        let sleep_until = next_due.unwrap_or(u64::MAX);
        let delay = Duration::from_millis(sleep_until.saturating_sub(clock()));
        let sleep = tokio::time::sleep(delay);
        tokio::pin!(sleep);

        loop {
            tokio::select! {
                _ = &mut sleep => break,
                event = event_rx.recv() => {
                    match event {
                        Ok(StoreEvent::CronScheduleChanged) => {
                            // Schedule changed — break to re-check the
                            // index from the top of the outer loop.
                            break;
                        }
                        Ok(StoreEvent::IndexRebuilt) => break,
                        Err(broadcast::error::RecvError::Lagged(_)) => break,
                        Err(broadcast::error::RecvError::Closed) => {
                            tracing::debug!("cron scheduler stopped");
                            return;
                        }
                        _ => {} // Ignore job events.
                    }
                }
                _ = shutdown.changed() => {
                    tracing::debug!("cron scheduler stopped");
                    return;
                }
            }
        }
    }

    tracing::debug!("cron scheduler stopped");
}

/// Process all due cron entries and enqueue their jobs.
///
/// Returns the number of entries that failed and were skipped. Those
/// entries are still due, so the caller should wait before another pass.
async fn process_due_entries(
    store: &Store,
    clock: &impl Fn() -> u64,
) -> Result<usize, crate::store::StoreError> {
    let now = clock();
    let due = store.next_due_cron_entries(now);
    let mut skipped = 0;

    for (_, group, entry_name) in due {
        match store.promote_cron_entry(&group, &entry_name, clock()).await {
            Ok(Some(entry)) => {
                tracing::info!(
                    group = %group,
                    entry = %entry_name,
                    next_enqueue_at = ?entry.next_enqueue_at,
                    "cron job enqueued"
                );
            }
            Ok(None) => {
                // Entry was paused, not due, or deleted — skip silently.
            }
            Err(e) => {
                // Skip, don't abort. A failure here is specific to one
                // entry — an expression an older version accepted, a
                // timezone that no longer resolves — and returning
                // would drop every remaining due entry in this pass,
                // every tick, for as long as the bad entry is due.
                tracing::error!(
                    group = %group,
                    entry = %entry_name,
                    %e,
                    "failed to enqueue cron job, skipping entry"
                );
                skipped += 1;
            }
        }
    }

    Ok(skipped)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::license::{License, Tier};
    use crate::state::{AppState, DEFAULT_GLOBAL_IN_FLIGHT_LIMIT, DEFAULT_HEARTBEAT_INTERVAL_MS};
    use crate::store::{
        CronEntryOptions, EnqueueOptions, ListJobsOptions, ReplaceCronGroupOptions, Store,
        StoreEvent,
    };
    use std::sync::RwLock;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn test_store() -> Store {
        Store::open_temp(Default::default())
    }

    fn test_clock() -> (Arc<AtomicU64>, Arc<AtomicU64>) {
        // Fixed base: 2023-11-14 22:13:20 UTC
        let time = Arc::new(AtomicU64::new(1_700_000_000_000));
        (Arc::clone(&time), time)
    }

    fn clock_fn(clock: &Arc<AtomicU64>) -> impl Fn() -> u64 + Send + Sync + 'static {
        let t = Arc::clone(clock);
        move || t.load(Ordering::Relaxed)
    }

    fn pro_license() -> License {
        License::Licensed {
            licensee_id: "test".into(),
            licensee_name: "Test".into(),
            tier: Tier::Pro,
            expires_at: u64::MAX,
        }
    }

    fn test_state(store: Store, clock: &Arc<AtomicU64>) -> Arc<AppState> {
        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        std::mem::forget(_shutdown_tx);
        let (admin_events, _) = broadcast::channel(64);
        Arc::new(AppState {
            license: RwLock::new(License::Free),
            store,
            heartbeat_interval_ms: Duration::from_millis(DEFAULT_HEARTBEAT_INTERVAL_MS),
            global_in_flight_limit: DEFAULT_GLOBAL_IN_FLIGHT_LIMIT,
            shutdown: shutdown_rx,
            clock: Arc::new(clock_fn(clock)),
            admin_events,
            start_time: std::time::Instant::now(),
        })
    }

    fn cron_entry(name: &str, expression: &str) -> CronEntryOptions {
        CronEntryOptions {
            name: name.to_string(),
            expression: expression.to_string(),
            timezone: None,
            paused: None,
            job: EnqueueOptions::new("test_job", "cron-q", serde_json::json!({})),
        }
    }

    /// Wait for a `JobDispatchable` event on the store's broadcast channel.
    /// Times out after 5 seconds (real time) to avoid hanging on failure.
    async fn wait_for_job_dispatchable(store: &Store) {
        let mut rx = store.subscribe();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            tokio::select! {
                event = rx.recv() => {
                    match event {
                        Ok(StoreEvent::JobDispatchable { .. }) => return,
                        Err(broadcast::error::RecvError::Closed) => {
                            panic!("store event channel closed while waiting for JobDispatchable");
                        }
                        _ => continue,
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    panic!("timed out waiting for JobDispatchable event");
                }
            }
        }
    }

    /// Brief yield to let the scheduler process. Used for negative tests
    /// (asserting nothing happened) where we can't wait for a specific event.
    async fn yield_scheduler() {
        for _ in 0..40 {
            std::thread::sleep(Duration::from_millis(2));
            tokio::task::yield_now().await;
        }
    }

    /// An entry that cannot be promoted must not take the rest of the
    /// pass down with it. The realistic cause is a stored expression an
    /// older version accepted and this one does not; because that entry
    /// stays due, aborting the pass would starve every other entry on
    /// every tick rather than just the broken one.
    #[tokio::test(start_paused = true)]
    async fn failing_entry_does_not_block_the_rest_of_the_pass() {
        let store = test_store();
        let (clock, _) = test_clock();
        let t = clock.load(Ordering::Relaxed);

        store
            .replace_cron_group(
                "default",
                ReplaceCronGroupOptions {
                    paused: None,
                    timezone: None,
                    entries: vec![cron_entry("e1", "* * * * *"), cron_entry("e2", "* * * * *")],
                },
                t,
            )
            .await
            .unwrap();

        // Break whichever entry the scheduler will reach first, so the
        // test fails if the error aborts the pass.
        let due = store.next_due_cron_entries(u64::MAX);
        assert_eq!(due.len(), 2);
        let (_, group, first) = due[0].clone();
        let (_, _, second) = due[1].clone();

        store
            .set_cron_expression_unvalidated(&group, &first, "not a cron expression")
            .await
            .unwrap();

        let due_at = store
            .get_cron_entry(&group, &second)
            .await
            .unwrap()
            .unwrap()
            .next_enqueue_at
            .unwrap();
        clock.store(due_at + 1, Ordering::Relaxed);

        // The pass itself succeeds — the broken entry is logged and skipped.
        let skipped = process_due_entries(&store, &clock_fn(&clock))
            .await
            .unwrap();
        assert_eq!(skipped, 1);

        let jobs = store
            .list_jobs(ListJobsOptions::new().queues(["cron-q".to_string()].into()))
            .await
            .unwrap();
        assert_eq!(
            jobs.jobs.len(),
            1,
            "the healthy entry should still have fired"
        );

        // The broken entry did not advance; the healthy one did.
        let broken = store.get_cron_entry(&group, &first).await.unwrap().unwrap();
        assert_eq!(broken.last_enqueue_at, None);
        let healthy = store
            .get_cron_entry(&group, &second)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(healthy.last_enqueue_at, Some(due_at + 1));
    }

    /// An entry that stays due because it cannot be promoted must not
    /// make the scheduler spin. Each pass reads the clock, so with time
    /// frozen the number of reads is a direct count of passes: a
    /// scheduler that waits between attempts makes a handful, one that
    /// re-runs the pass immediately makes one per chance it gets.
    #[tokio::test(start_paused = true)]
    async fn unpromotable_entry_does_not_spin_the_scheduler() {
        let store = test_store();
        let (clock, _) = test_clock();
        let state = test_state(store.clone(), &clock);
        *state.license.write().unwrap() = pro_license();

        let t = clock.load(Ordering::Relaxed);

        store
            .replace_cron_group(
                "default",
                ReplaceCronGroupOptions {
                    paused: None,
                    timezone: None,
                    entries: vec![cron_entry("e1", "* * * * *")],
                },
                t,
            )
            .await
            .unwrap();

        store
            .set_cron_expression_unvalidated("default", "e1", "not a cron expression")
            .await
            .unwrap();

        let due_at = store
            .get_cron_entry("default", "e1")
            .await
            .unwrap()
            .unwrap()
            .next_enqueue_at
            .unwrap();
        clock.store(due_at + 1, Ordering::Relaxed);

        let reads = Arc::new(AtomicU64::new(0));
        let counting_clock = {
            let reads = Arc::clone(&reads);
            let inner = clock_fn(&clock);
            move || {
                reads.fetch_add(1, Ordering::Relaxed);
                inner()
            }
        };

        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        tokio::spawn(run(state.clone(), counting_clock, shutdown_rx));

        yield_scheduler().await;

        let passes = reads.load(Ordering::Relaxed);
        assert!(
            passes < 20,
            "scheduler read the clock {passes} times with time frozen; \
             it is retrying the unpromotable entry in a tight loop"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn promotes_due_cron_entry() {
        let store = test_store();
        let (clock, _) = test_clock();
        let state = test_state(store.clone(), &clock);
        *state.license.write().unwrap() = pro_license();

        let t = clock.load(Ordering::Relaxed);

        store
            .replace_cron_group(
                "default",
                ReplaceCronGroupOptions {
                    paused: None,
                    timezone: None,
                    entries: vec![cron_entry("e1", "* * * * *")],
                },
                t,
            )
            .await
            .unwrap();

        let entry = store
            .get_cron_entry("default", "e1")
            .await
            .unwrap()
            .unwrap();
        let due_at = entry.next_enqueue_at.unwrap();

        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        tokio::spawn(run(state.clone(), clock_fn(&clock), shutdown_rx));

        // Advance past the due time and wait for the job to be created.
        clock.store(due_at + 1, Ordering::Relaxed);
        tokio::time::advance(Duration::from_millis(due_at - t + 1)).await;
        wait_for_job_dispatchable(&store).await;

        let jobs = store
            .list_jobs(ListJobsOptions::new().queues(["cron-q".to_string()].into()))
            .await
            .unwrap();
        assert_eq!(jobs.jobs.len(), 1);
        assert_eq!(jobs.jobs[0].job_type, "test_job");

        let updated = store
            .get_cron_entry("default", "e1")
            .await
            .unwrap()
            .unwrap();
        assert!(updated.next_enqueue_at.unwrap() > due_at);
        assert_eq!(updated.last_enqueue_at, Some(due_at + 1));
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_promote_before_due() {
        let store = test_store();
        let (clock, _) = test_clock();
        let state = test_state(store.clone(), &clock);
        *state.license.write().unwrap() = pro_license();

        let t = clock.load(Ordering::Relaxed);

        store
            .replace_cron_group(
                "default",
                ReplaceCronGroupOptions {
                    paused: None,
                    timezone: None,
                    entries: vec![cron_entry("e1", "* * * * *")],
                },
                t,
            )
            .await
            .unwrap();

        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        tokio::spawn(run(state.clone(), clock_fn(&clock), shutdown_rx));

        // Advance only a small amount — not past the entry's due time.
        clock.store(t + 5_000, Ordering::Relaxed);
        tokio::time::advance(Duration::from_millis(5_000)).await;
        yield_scheduler().await;

        let jobs = store
            .list_jobs(ListJobsOptions::new().queues(["cron-q".to_string()].into()))
            .await
            .unwrap();
        assert!(jobs.jobs.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn wakes_on_schedule_changed_event() {
        let store = test_store();
        let (clock, _) = test_clock();
        let state = test_state(store.clone(), &clock);
        *state.license.write().unwrap() = pro_license();

        let t = clock.load(Ordering::Relaxed);

        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        tokio::spawn(run(state.clone(), clock_fn(&clock), shutdown_rx));

        // Let the scheduler start and go to sleep (no entries yet).
        yield_scheduler().await;

        // Add a cron entry — this emits CronScheduleChanged.
        store
            .replace_cron_group(
                "default",
                ReplaceCronGroupOptions {
                    paused: None,
                    timezone: None,
                    entries: vec![cron_entry("e1", "* * * * *")],
                },
                t,
            )
            .await
            .unwrap();

        let entry = store
            .get_cron_entry("default", "e1")
            .await
            .unwrap()
            .unwrap();
        let due_at = entry.next_enqueue_at.unwrap();

        // Advance past the due time. The CronScheduleChanged event should
        // have already woken the scheduler.
        clock.store(due_at + 1, Ordering::Relaxed);
        tokio::time::advance(Duration::from_millis(due_at - t + 1)).await;
        wait_for_job_dispatchable(&store).await;

        let jobs = store
            .list_jobs(ListJobsOptions::new().queues(["cron-q".to_string()].into()))
            .await
            .unwrap();
        assert_eq!(jobs.jobs.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn stops_on_shutdown_signal() {
        let store = test_store();
        let (clock, _) = test_clock();
        let state = test_state(store, &clock);

        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let handle = tokio::spawn(run(state, clock_fn(&clock), shutdown_rx));

        yield_scheduler().await;

        drop(shutdown_tx);
        yield_scheduler().await;

        tokio::time::advance(Duration::from_secs(2)).await;
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn skips_when_license_not_valid() {
        let store = test_store();
        let (clock, _) = test_clock();
        let state = test_state(store.clone(), &clock);
        // License is Free (default) — cron scheduling not available.

        let t = clock.load(Ordering::Relaxed);

        store
            .replace_cron_group(
                "default",
                ReplaceCronGroupOptions {
                    paused: None,
                    timezone: None,
                    entries: vec![cron_entry("e1", "* * * * *")],
                },
                t,
            )
            .await
            .unwrap();

        let entry = store
            .get_cron_entry("default", "e1")
            .await
            .unwrap()
            .unwrap();
        let due_at = entry.next_enqueue_at.unwrap();

        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        tokio::spawn(run(state.clone(), clock_fn(&clock), shutdown_rx));

        // Advance past the due time.
        clock.store(due_at + 1, Ordering::Relaxed);
        tokio::time::advance(Duration::from_millis(due_at - t + 1)).await;
        yield_scheduler().await;

        // No jobs should be enqueued — license doesn't permit cron scheduling.
        let jobs = store
            .list_jobs(ListJobsOptions::new().queues(["cron-q".to_string()].into()))
            .await
            .unwrap();
        assert!(jobs.jobs.is_empty());
    }
}
