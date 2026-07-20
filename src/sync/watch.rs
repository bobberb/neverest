// This file is part of Neverest, a CLI to synchronize emails.
//
// Copyright (C) 2024-2026  soywod <pimalaya.org@posteo.net>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

//! Continuous / watch mode (proof of concept).
//!
//! Hybrid strategy solving upstream issue #18 ("neverest exits after
//! each sync; I want it to keep running"): IDLE-watch a small set of
//! "hot" mailboxes on each side that supports it for near-instant
//! reaction, backed by a periodic full-sync fallback covering every
//! configured mailbox. Credentials load once at startup (Pool +
//! watcher clients) and the process stays alive, so the secret store is
//! never re-prompted per sync.

use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, RecvTimeoutError},
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow};
use io_email::{
    client::EmailClientStdError,
    event::WatchEvent,
};
use log::{debug, error, info, warn};

use crate::{
    client,
    config::{AccountConfig, MailboxFilter, SideConfig},
    side::Side,
    sync::{self, pool::Pool, report::SyncReport},
};

/// Longest a watcher backs off before retrying a dropped IDLE
/// connection (mirrors ImapGoose: 1s, 2s, 4s … capped at 5 min).
const MAX_BACKOFF: Duration = Duration::from_secs(300);

/// Quiet window used to coalesce a burst of watch events into a single
/// targeted sync.
const DEBOUNCE: Duration = Duration::from_secs(2);

/// Runs continuous sync until a shutdown signal (SIGINT/SIGTERM) is
/// received. Does one initial full sync, then reacts to IDLE events on
/// `hot_mailboxes` and runs a full sync every `interval`.
pub fn run(
    name: &str,
    account_config: &AccountConfig,
    pool: &mut Pool,
    hot_mailboxes: &[String],
    interval: Duration,
    dry_run: bool,
) -> Result<()> {
    let shutdown = Arc::new(AtomicBool::new(false));
    install_signal_handler(shutdown.clone())?;

    // 1. Prime state with a full sync before watching, so the first
    //    targeted sync only carries genuinely new deltas.
    info!("watch: initial full sync for `{name}`");
    match sync::run(name, account_config, pool, None, dry_run) {
        Ok(report) => log_report(name, "full", &report),
        Err(err) => warn!("watch: initial full sync failed: {err:#}"),
    }

    // 2. Spawn one dedicated IDLE watcher per (side, hot mailbox). Each
    //    watcher owns its own reconnect/backoff loop so the main thread
    //    never manages respawns.
    let (tx, rx) = mpsc::channel::<WatchEvent>();

    thread::scope(|scope| -> Result<()> {
        let mut spawned = 0usize;
        for (side, side_cfg) in [
            (Side::Left, &account_config.left),
            (Side::Right, &account_config.right),
        ] {
            for mailbox in hot_mailboxes {
                let shutdown = shutdown.clone();
                let tx = tx.clone();
                let side_cfg = side_cfg.clone();
                let mailbox = mailbox.clone();
                scope.spawn(move || watcher_loop(side, side_cfg, mailbox, shutdown, tx));
                spawned += 1;
            }
        }
        // Drop our own sender so `rx.recv` can only block on the
        // watchers; when they all exit on shutdown, recv unblocks.
        drop(tx);

        info!(
            "watch: {spawned} IDLE watcher(s) armed, full-sync fallback every {}s",
            interval.as_secs()
        );

        event_loop(name, account_config, pool, &rx, interval, dry_run, &shutdown);
        Ok(())
    })?;

    info!("watch: shut down cleanly for `{name}`");
    Ok(())
}

/// Main-thread loop: drains watch events (debounced into targeted
/// syncs) and enforces the periodic full-sync deadline. Returns when
/// `shutdown` is set and every watcher's sender has been dropped.
fn event_loop(
    name: &str,
    account_config: &AccountConfig,
    pool: &mut Pool,
    rx: &mpsc::Receiver<WatchEvent>,
    interval: Duration,
    dry_run: bool,
    shutdown: &AtomicBool,
) {
    let mut next_full = Instant::now() + interval;

    loop {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }

        let now = Instant::now();
        let wait = next_full.saturating_duration_since(now);

        match rx.recv_timeout(wait) {
            Ok(event) => {
                let Some(mailbox) = changed_mailbox(&event) else {
                    continue; // KeepAlive
                };

                let mut pending: BTreeSet<String> = BTreeSet::new();
                pending.insert(mailbox);
                drain_burst(rx, &mut pending);

                info!("watch: change in {pending:?}, running targeted sync");
                let filter = MailboxFilter::Include(pending.into_iter().collect());
                match sync::run(name, account_config, pool, Some(filter), dry_run) {
                    Ok(report) => log_report(name, "targeted", &report),
                    Err(err) => warn!("watch: targeted sync failed: {err:#}"),
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                info!("watch: interval elapsed, running full sync");
                match sync::run(name, account_config, pool, None, dry_run) {
                    Ok(report) => log_report(name, "full", &report),
                    Err(err) => warn!("watch: interval full sync failed: {err:#}"),
                }
                next_full = Instant::now() + interval;
            }
            Err(RecvTimeoutError::Disconnected) => {
                // Every watcher exited (shutdown path). Nothing left to
                // watch; leave the loop.
                debug!("watch: all watchers disconnected");
                break;
            }
        }
    }
}

/// Keeps pulling events for a short quiet window so a burst (e.g. a bulk
/// move) collapses into one sync. Extends the window on each new event.
fn drain_burst(rx: &mpsc::Receiver<WatchEvent>, pending: &mut BTreeSet<String>) {
    while let Ok(event) = rx.recv_timeout(DEBOUNCE) {
        if let Some(mailbox) = changed_mailbox(&event) {
            pending.insert(mailbox);
        }
    }
}

/// Maps a watch event to the mailbox that changed, or `None` for a
/// `KeepAlive` (which carries no change).
fn changed_mailbox(event: &WatchEvent) -> Option<String> {
    match event {
        WatchEvent::EnvelopeAdded { mailbox, .. }
        | WatchEvent::EnvelopeRemoved { mailbox, .. }
        | WatchEvent::FlagsAdded { mailbox, .. }
        | WatchEvent::FlagsRemoved { mailbox, .. } => Some(mailbox.clone()),
        WatchEvent::KeepAlive => None,
    }
}

/// One watcher thread: opens a dedicated client for `(side, mailbox)`
/// and blocks in `watch_mailbox`. On error (and if not shutting down) it
/// reconnects with exponential backoff capped at [`MAX_BACKOFF`]. If the
/// backend does not support watching (m2dir/Maildir), it logs once and
/// returns, leaving the interval fallback to cover that mailbox.
fn watcher_loop(
    side: Side,
    side_cfg: SideConfig,
    mailbox: String,
    shutdown: Arc<AtomicBool>,
    tx: mpsc::Sender<WatchEvent>,
) {
    let mut backoff = Duration::from_secs(1);

    while !shutdown.load(Ordering::SeqCst) {
        let mut client = match client::open(side_cfg.clone()) {
            Ok(client) => client,
            Err(err) => {
                warn!("watch: {side} `{mailbox}` open failed, retrying in {backoff:?}: {err:#}");
                sleep_backoff(&shutdown, &mut backoff);
                continue;
            }
        };

        debug!("watch: {side} `{mailbox}` IDLE established");
        match client.watch_mailbox(&mailbox, shutdown.clone(), tx.clone()) {
            Ok(()) => {
                // Clean return only happens when shutdown was flipped.
                debug!("watch: {side} `{mailbox}` watcher stopped");
                return;
            }
            Err(EmailClientStdError::UnsupportedOperation)
            | Err(EmailClientStdError::NoBackendRegistered) => {
                warn!(
                    "watch: {side} `{mailbox}` backend does not support watching; \
                     interval fallback will cover it"
                );
                return;
            }
            Err(err) => {
                if shutdown.load(Ordering::SeqCst) {
                    return;
                }
                error!("watch: {side} `{mailbox}` IDLE dropped, retrying in {backoff:?}: {err}");
                sleep_backoff(&shutdown, &mut backoff);
                continue;
            }
        }
    }
}

/// Sleeps for the current backoff in short slices so a shutdown request
/// interrupts promptly, then doubles it up to [`MAX_BACKOFF`].
fn sleep_backoff(shutdown: &AtomicBool, backoff: &mut Duration) {
    let deadline = Instant::now() + *backoff;
    while Instant::now() < deadline {
        if shutdown.load(Ordering::SeqCst) {
            return;
        }
        thread::sleep(Duration::from_millis(200).min(deadline - Instant::now()));
    }
    *backoff = (*backoff * 2).min(MAX_BACKOFF);
}

/// Installs a SIGINT/SIGTERM handler that flips `shutdown`. Watchers
/// observe the flag on their next IDLE timeout / retry tick, drop their
/// senders, and the event loop unblocks.
fn install_signal_handler(shutdown: Arc<AtomicBool>) -> Result<()> {
    for signal in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        signal_hook::flag::register(signal, shutdown.clone())
            .map_err(|err| anyhow!("register signal handler: {err}"))?;
    }
    Ok(())
}

/// Concise per-sync summary for the daemon log (the one-shot
/// `printer.out` path is not used in watch mode).
fn log_report(name: &str, kind: &str, report: &SyncReport) {
    let mailbox_hunks = report.mailbox.patch.len();
    let email_hunks = report.email.patch.len();
    let errors = report
        .mailbox
        .patch
        .iter()
        .filter(|e| e.error.is_some())
        .count()
        + report
            .email
            .patch
            .iter()
            .filter(|e| e.error.is_some())
            .count();

    info!(
        "watch: {kind} sync `{name}` done — {mailbox_hunks} mailbox hunk(s), \
         {email_hunks} message hunk(s), {errors} error(s)"
    );
}
