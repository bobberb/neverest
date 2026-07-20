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

//! `neverest sync` command: opens the worker pool, runs the sync and
//! prints the resulting [`crate::sync::report::SyncReport`].

use std::{
    fs::{File, TryLockError},
    path::PathBuf,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use clap::{ArgAction, Parser};
use log::info;
use pimalaya_cli::{clap::args::AccountFlag, printer::Printer, spinner::Spinner};
use pimalaya_config::toml::TomlConfig;

use crate::{
    config::{Config, MailboxFilter},
    sync::{self, pool::Pool, state::StateSnapshot},
};

/// Synchronizes mailboxes and messages between the configured left and
/// right sides.
#[derive(Debug, Parser)]
pub struct SyncCommand {
    #[command(flatten)]
    pub account: AccountFlag,

    /// Run the synchronization without applying any changes; only
    /// prints the patch that would have been applied.
    #[arg(long, short = 'd')]
    pub dry_run: bool,

    /// Synchronize only the given mailbox names (repeatable, ASCII
    /// case-insensitive).
    #[arg(long, short = 'm')]
    #[arg(value_name = "MAILBOX", action = ArgAction::Append)]
    #[arg(conflicts_with = "exclude_mailbox", conflicts_with = "all_mailboxes")]
    pub include_mailbox: Vec<String>,

    /// Skip the given mailbox names (repeatable, ASCII case-insensitive).
    #[arg(long, short = 'x')]
    #[arg(value_name = "MAILBOX", action = ArgAction::Append)]
    #[arg(conflicts_with = "include_mailbox", conflicts_with = "all_mailboxes")]
    pub exclude_mailbox: Vec<String>,

    /// Synchronize every mailbox on both sides, ignoring config filters.
    #[arg(long, short = 'A')]
    #[arg(conflicts_with = "include_mailbox", conflicts_with = "exclude_mailbox")]
    pub all_mailboxes: bool,

    /// Drop the persisted sync state before running; restricted to
    /// `--include-mailbox` entries when set.
    #[arg(long)]
    pub reset: bool,

    /// Keep running after the first sync: IDLE-watch the hot mailboxes
    /// for near-instant reaction plus a periodic full-sync fallback.
    /// Credentials load once at startup and the process stays alive.
    #[arg(long)]
    pub watch: bool,

    /// Full-sync fallback period in watch mode (e.g. `30s`, `5m`, `1h`,
    /// or a plain number of seconds). Covers every configured mailbox.
    #[arg(long, value_name = "DURATION", default_value = "5m")]
    #[arg(value_parser = parse_duration)]
    pub interval: Duration,

    /// Mailbox to IDLE-watch in watch mode (repeatable). Defaults to
    /// `INBOX`. Watched mailboxes react near-instantly; all others are
    /// covered by the interval fallback.
    #[arg(long, value_name = "MAILBOX", action = ArgAction::Append)]
    pub watch_mailbox: Vec<String>,
}

/// Parses a simple duration: a bare integer is seconds, or an integer
/// suffixed with `s`/`m`/`h`/`d`. Hand-rolled to avoid a new crate.
fn parse_duration(raw: &str) -> Result<Duration, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err("empty duration".into());
    }

    let (digits, unit_secs) = match raw.strip_suffix(['s', 'S']) {
        Some(rest) => (rest, 1),
        None => match raw.strip_suffix(['m', 'M']) {
            Some(rest) => (rest, 60),
            None => match raw.strip_suffix(['h', 'H']) {
                Some(rest) => (rest, 60 * 60),
                None => match raw.strip_suffix(['d', 'D']) {
                    Some(rest) => (rest, 60 * 60 * 24),
                    None => (raw, 1),
                },
            },
        },
    };

    let value: u64 = digits
        .trim()
        .parse()
        .map_err(|_| format!("invalid duration `{raw}`"))?;

    Ok(Duration::from_secs(value * unit_secs))
}

impl SyncCommand {
    pub fn execute(self, printer: &mut impl Printer, config_paths: &[PathBuf]) -> Result<()> {
        let mut config = Config::load_or_wizard(config_paths)?;

        let account_name = self.account.name.as_deref();
        let Some((name, account_config)) = config.take_account(account_name)? else {
            bail!("Cannot find account");
        };

        let state = StateSnapshot::path(&name)?;
        if !state.exists() {
            bail!("Account `{name}` not initialized, run `init -a {name}` first");
        }

        // NOTE: advisory flock held for the whole sync; the kernel
        // releases it on FD close (normal exit or crash), so no PID
        // file to clean up.
        let lock_path = state.with_file_name("sync.lock");
        let _sync_lock = {
            let file = File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&lock_path)
                .context(format!("Open sync lock `{}` error", lock_path.display()))?;

            match file.try_lock() {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => {
                    bail!("Another sync is already running for account `{name}`");
                }
                Err(TryLockError::Error(err)) => {
                    return Err(err)
                        .context(format!("Acquire sync lock `{}` error", lock_path.display()));
                }
            }

            file
        };

        if self.reset {
            let mut snapshot = StateSnapshot::load(&state)?;
            snapshot.resync(&self.include_mailbox);
            snapshot
                .save(&state)
                .context(format!("Clear state `{}` for --resync", state.display()))?;
            if self.include_mailbox.is_empty() {
                info!("resync: cleared state for `{name}`");
            } else {
                info!(
                    "resync: cleared {} mailbox(es) for `{name}`",
                    self.include_mailbox.len()
                );
            }
        }

        let s = Spinner::start("Opening worker pool…");
        let mut pool = Pool::open(account_config.left.clone(), account_config.right.clone())?;
        s.success(format!(
            "Opened worker pool ({} left, {} right)",
            pool.left.len(),
            pool.right.len()
        ));

        if self.watch {
            // NOTE: the `_sync_lock` flock guard lives until the end of
            // this function, so it stays held for the whole watch
            // lifetime (released on FD close when watch::run returns).
            let hot = if self.watch_mailbox.is_empty() {
                vec!["INBOX".to_string()]
            } else {
                self.watch_mailbox.clone()
            };
            return sync::watch::run(
                &name,
                &account_config,
                &mut pool,
                &hot,
                self.interval,
                self.dry_run,
            );
        }

        let cli_filter = if !self.include_mailbox.is_empty() {
            Some(MailboxFilter::Include(self.include_mailbox.clone()))
        } else if !self.exclude_mailbox.is_empty() {
            Some(MailboxFilter::Exclude(self.exclude_mailbox.clone()))
        } else if self.all_mailboxes {
            Some(MailboxFilter::All)
        } else {
            None
        };

        let report = sync::run(&name, &account_config, &mut pool, cli_filter, self.dry_run)?;

        printer.out(report)
    }
}
