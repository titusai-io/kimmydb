//! `kimmyd` — the KimmyDB server.

mod aggmem;
mod allocator;
mod backlog;
mod cachemem;
mod cli;
mod config;
mod connection_memory;
mod facts;
mod front;
mod lifecycle;
mod logging;
mod node;
mod probation;
mod supervision;
mod yielding;

use anyhow::{Context, Result};
use clap::Parser;

use crate::cli::{Cli, Command};

// The global allocator, set in the binary and nowhere else. The release
// binary is a static musl build on every channel, and musl's malloc takes one
// lock per allocation: at eight concurrent clients a paged `find` ran
// thirteen times slower than the same code against glibc. mimalloc recovers
// it on every target alike (ADR-117; the table is in docs/benchmarks.md).
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> Result<()> {
    // On Linux this was already applied before mimalloc's own constructor via
    // `.init_array.00100`; calling it again here is idempotent and covers
    // non-Linux targets (ADR-288).
    allocator::ensure_defaults();

    let cli = Cli::parse();

    // Resolve and validate configuration before starting the runtime, so a
    // misconfiguration is a clean one-line error rather than a panic buried in
    // a worker thread.
    let config = cli.resolve()?;

    // The command is decided *before* logging is installed, which it did not
    // used to be. Telemetry is only handed to the subscriber for `run`:
    // `check-config` and `restore` neither serve nor last more than a moment,
    // and starting an exporter for them would mean validating a file opens a
    // connection to production's collector.
    let command = cli.command.unwrap_or(Command::Run);
    let telemetry = matches!(command, Command::Run).then_some(&config.telemetry);
    let to_stderr = matches!(command, Command::CheckStore);
    let telemetry_guard = logging::init(&config.log, telemetry, to_stderr)?;

    match command {
        Command::CheckConfig => {
            println!("{}", toml::to_string_pretty(&config)?);
            eprintln!("configuration is valid");

            // What is unset above and derived from the memory, as the start would find it on this machine: the TOML
            // cannot show it, because pasted back it would be a setting.
            let memory = crate::aggmem::detect_system();
            eprintln!("{}", config.caches(&memory).describe());
            eprintln!("{}", config.aggregate.resolve(memory).describe());

            // Said in words as well as printed as TOML above, because this is
            // the setting whose effect — a 403 or 404 from the login route —
            // is met somewhere other than where it was configured. Only when
            // it is not the default: a default printed every time is a
            // default nobody reads.
            match config.auth.local.login_mode()? {
                kimmy_api::LocalLogin::Always => {}
                kimmy_api::LocalLogin::LoopbackOnly => eprintln!(
                    "local login is restricted to loopback connections: `kimmy login <user>` \
                     works from this host only, judged by the TCP peer (a reverse proxy on \
                     this host will look like loopback). Tokens already issued keep working."
                ),
                kimmy_api::LocalLogin::Disabled => eprintln!(
                    "local login is disabled: /v1/auth/login answers 404 and only the identity \
                     provider can authenticate a caller. Tokens already issued keep working."
                ),
            }

            // The one check that needs the network, and the only place it is
            // ever fatal. The server retries instead of refusing, because a
            // briefly unreachable identity provider must not stop a database
            // from restarting — which means a misspelled issuer would
            // otherwise show up as a warning in a log and federated tokens
            // failing forever. Here, an operator is watching.
            if config.auth.oidc.is_configured() {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .context("building the tokio runtime")?;
                let issuer = config.auth.oidc.issuer.as_deref().unwrap_or("");
                // Said here as well as at startup, because this is where an
                // operator comes to find out why a client cannot discover them.
                match config.auth.oidc.settings().and_then(|s| {
                    s.resource_identifier().map(|r| (r.to_string(), s.audience.clone()))
                }) {
                    Some((resource, _)) => eprintln!(
                        "this node publishes protected resource metadata for {resource} at \
                         {path}, so `kimmy login --url ...` needs no other configuration",
                        path = kimmy_auth::PROTECTED_RESOURCE_METADATA_PATH
                    ),
                    None => eprintln!(
                        "note: auth.oidc.audience is not an https URI, so no protected resource \
                         metadata is published and a client cannot ask for a token scoped to \
                         this node. Tokens will carry whatever audience the provider defaults \
                         to, shared with every other resource that trusts it."
                    ),
                }
                match runtime.block_on(node::probe_oidc(&config.auth.oidc)) {
                    Ok(keys) => eprintln!(
                        "identity provider {issuer} answered discovery and published {keys} \
                         signing key(s)"
                    ),
                    Err(e) => {
                        eprintln!("identity provider {issuer} could not be reached: {e:#}");
                        eprintln!(
                            "note: the server does NOT refuse to start for this -- it retries in \
                             the background, and local users keep working meanwhile."
                        );
                        return Err(e.context("checking the OIDC provider"));
                    }
                }
            }
            Ok(())
        }
        Command::Restore { from, until, replace, allow_missing_vectors } => {
            // Into the configured data directory, at the same filename a node
            // opens, so that starting the node afterwards needs no extra flag.
            let target = config.storage.data_dir.join("kimmy.redb");
            std::fs::create_dir_all(&config.storage.data_dir).with_context(|| {
                format!("creating data directory {}", config.storage.data_dir.display())
            })?;
            let mut file = std::fs::File::open(&from)
                .with_context(|| format!("opening the backup {}", from.display()))?;

            let info = kimmy_storage::backup::restore(&target, &mut file)
                .with_context(|| format!("restoring into {}", target.display()))?;
            // A halted host's directory holds a containment file naming the newest epoch it was
            // told of (D13 containment, ADR-274): the restore mints strictly above it, in every
            // open it makes.
            let floor = match info.node {
                Some(node) => {
                    kimmy_cluster::containment::restore_floor(&config.storage.data_dir, node)
                        .context("reading the containment file")?
                }
                None => None,
            };
            // What it holds for the database file follows the memory here too (ADR-334).
            let held = cachemem::held_for_the_file(&aggmem::detect_system());
            let open_options = kimmy_storage::OpenOptions::new()
                .held_for_the_file(usize::try_from(held).unwrap_or(usize::MAX));
            let open_options = match floor {
                Some(floor) => open_options.epoch_floor(floor),
                None => open_options,
            };

            eprintln!(
                "restored {} records into {} (node {}, backup taken at {})",
                info.records,
                target.display(),
                info.node.map(|n| n.to_string()).unwrap_or_else(|| "unknown".into()),
                info.created_ms,
            );
            if let Some(until_ms) = until {
                // Opened only after the restore has written the file, because
                // the rewind reads the oplog the restore just put there.
                let engine = kimmy_storage::Engine::open_with(&target, &open_options)
                    .with_context(|| format!("opening {} to rewind it", target.display()))?;
                let options = kimmy_storage::rewind::RewindOptions { allow_missing_vectors };
                let outcome = engine
                    .rewind_to_with(kimmy_core::Hlc::new(until_ms, 0), options)
                    .context("rewinding to the requested point in time")?;
                eprintln!(
                    "rewound to {until_ms}: {} document(s) reverted, {} removed, {} oplog \
                     entries discarded",
                    outcome.reverted, outcome.removed, outcome.oplog_discarded,
                );
                print_vectors_given_up_server(&outcome.vectors_given_up_server);
                print_vectors_given_up_client(&outcome.vectors_given_up_client);
                eprintln!(
                    "note: a rewound database has had history removed. Do not let it rejoin a \
                     cluster that still holds the undone writes -- anti-entropy would put them \
                     back."
                );
            }

            // A restored store is behind whatever its cluster has written since
            // the backup, and writes this node made after it are gone: it is
            // marked until it has caught up (ADR-202). What a start and the guard's pass
            // do with the file is the daemon's (ADR-274).
            kimmy_cluster::catchup::write_marker(
                &config.storage.data_dir,
                kimmy_cluster::CatchUpReason::Restored,
            )
            .context("writing the catching-up marker")?;
            // Where the first start's replay of the node's own origin begins: the
            // position the backup holds, so what the node made after it is read back
            // from its peers even if a start before it reaches one writes first.
            let engine = kimmy_storage::Engine::open_with(&target, &open_options)
                .with_context(|| format!("opening {} to read its position", target.display()))?;
            let (position, minted) = (engine.own_position_at_open(), engine.epoch());
            // `--replace` names the epoch this restore minted, and is honoured only for a store on
            // it; a restore without it leaves no such entry behind.
            kimmy_cluster::containment::update_marker_file(&config.storage.data_dir, |held| {
                let mut containment = held?;
                containment.replace = replace.then_some(minted);
                Ok(containment)
            })
            .context("updating the containment file")?;
            kimmy_cluster::catchup::write_replay_floor(&config.storage.data_dir, position)
                .context("writing the replay floor")?;
            // Pay any vectors owed by the rewind ONLY AFTER `write_replay_floor`, so the replay
            // floor was captured before these empty sets are written.
            engine.pay_vectors_owed().context("paying vectors owed after point-in-time rewind")?;
            drop(engine);
            eprintln!(
                "note: this node is marked as catching up (kimmy.catching-up in the data \
                 directory). With clustering and membership on, its start also waits for the \
                 mistaken-restore guard, serving nothing until members' answers let it in, or, \
                 if this restore was given --replace, after one round of asking; a node whose \
                 seeds name no other member stays not ready unless --replace was given or a \
                 member that counts dials it. Once in, it refuses requests until it holds what \
                 its peers hold; only a --replace restore that hears of no other member, and \
                 whose every seed answers as this node, discards the mark then. With clustering \
                 off, or membership off and no other member in its seeds, the mark is discarded \
                 at the start."
            );

            // A restored directory has a database and no run behind it. The
            // marker says so, or the first start would warn about a run that
            // did not shut down cleanly when there was no run at all.
            lifecycle::record_exit(&config.storage.data_dir, lifecycle::Exit::Restore);

            eprintln!(
                "note: this database carries the original node's identity. Do not start it \
                 alongside the node it was taken from."
            );
            Ok(())
        }
        Command::CheckStore => {
            let target = config.storage.data_dir.join("kimmy.redb");
            // The exit marker is read by the check itself, once it holds the
            // store's lock.
            let mut options = kimmy_storage::check::CheckOptions {
                previous_run: lifecycle::previous_run_for_check,
                ..Default::default()
            };
            if let Ok(value) = std::env::var("KIMMY_TEST_CHECK_READ_MS") {
                let ms = value.parse::<u64>().ok();
                tracing::warn!(
                    KIMMY_TEST_CHECK_READ_MS = %value,
                    recognised = ms.is_some(),
                    "a test switch is set that slows every read of the store on purpose; unset \
                     KIMMY_TEST_CHECK_READ_MS outside a test"
                );
                if let Some(ms) = ms {
                    options.read_delay = std::time::Duration::from_millis(ms);
                }
            }
            stop_on_signal();
            let report = kimmy_storage::check::check_store(&target, &options);
            {
                use std::io::Write as _;
                let mut out = std::io::stdout().lock();
                writeln!(out, "{}", report.json_line())?;
                out.flush()?;
            }
            std::process::exit(report.exit_code());
        }
        Command::Run => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .context("building the tokio runtime")?;
            // A panic out of `run` loses the run's end with the future that
            // held it, so there is no engine to close. The runtime's shutdown
            // is bounded all the same, and the panic then goes on out of
            // `main`: exit 101, and no marker, which the next start reads as
            // unclean, as it is.
            let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                runtime.block_on(node::run(config))
            }));
            let end = match run {
                Ok(end) => end,
                Err(panic) => {
                    runtime.shutdown_timeout(node::RUNTIME_SHUTDOWN_FLOOR);
                    telemetry_guard.shutdown_within(logging::TELEMETRY_SHUTDOWN);
                    std::panic::resume_unwind(panic);
                }
            };
            // The runtime's shutdown is bounded, the engine is closed on this
            // thread, and only then is the exit marker written (ADR-147).
            let concluded = node::conclude(end, runtime);
            // Last, so the spans of the stop itself, `shutdown complete`
            // among them, are exported: a batch processor buffers, and the
            // last seconds before an exit are the part anybody debugging it
            // wants. Bounded, as everything after the signal is.
            telemetry_guard.shutdown_within(logging::TELEMETRY_SHUTDOWN);
            if let Err(e) = &concluded
                && e.downcast_ref::<node::StorageNotClosed>().is_some()
            {
                eprintln!("Error: {e:#}");
                std::process::exit(kimmy_task::EXIT_UNCLEAN_SHUTDOWN);
            }
            concluded
        }
    }
}

/// Maximum document ids shown inline in Case (b) server-re-embed summaries.
const SERVER_PREVIEW_IDS: usize = 20;

/// Format the Case (b) restore notice for server-embedded collections whose vectors at the target
/// could not be put back, grouped per collection.
fn format_vectors_given_up_server(
    docs: &[kimmy_storage::rewind::MissingVectorDoc],
) -> Option<String> {
    use std::collections::BTreeMap;
    use std::fmt::Write as _;

    if docs.is_empty() {
        return None;
    }
    let mut by_coll: BTreeMap<(&str, &str), Vec<&kimmy_core::DocId>> = BTreeMap::new();
    for doc in docs {
        by_coll.entry((doc.db.as_str(), doc.collection.as_str())).or_default().push(&doc.id);
    }
    let mut out = String::new();
    for ((db, coll), ids) in by_coll {
        let count = ids.len();
        let preview: Vec<String> =
            ids.iter().take(SERVER_PREVIEW_IDS).map(|id| id.to_string()).collect();
        let more = count.saturating_sub(preview.len());
        let _ = writeln!(
            out,
            "note: {db}.{coll}: vectors at the target could not be put back for at least \
             {count} document(s) on this member (documents given up on other members add to the \
             cost). Their vectors have been deleted, and the embedding provider will be asked \
             again once the cluster runs. They are missing from vector search until then, and \
             vectors a client put by hand for these documents are replaced. Affected (first {}): \
             {}{}",
            preview.len(),
            preview.join(", "),
            if more > 0 { format!(" and {more} more") } else { String::new() }
        );
    }
    Some(out)
}

fn print_vectors_given_up_server(docs: &[kimmy_storage::rewind::MissingVectorDoc]) {
    if let Some(text) = format_vectors_given_up_server(docs) {
        eprint!("{text}");
    }
}

/// Format the Case (c) notice when `--allow-missing-vectors` was passed: every affected document,
/// one per line, headed "left without vectors on every member".
fn format_vectors_given_up_client(
    docs: &[kimmy_storage::rewind::MissingVectorDoc],
) -> Option<String> {
    use std::fmt::Write as _;

    if docs.is_empty() {
        return None;
    }
    let mut out =
        format!("note: left without vectors on every member ({} document(s)):\n", docs.len());
    for doc in docs {
        let _ = writeln!(out, "  {}.{} {}", doc.db, doc.collection, doc.id);
    }
    Some(out)
}

fn print_vectors_given_up_client(docs: &[kimmy_storage::rewind::MissingVectorDoc]) {
    if let Some(text) = format_vectors_given_up_client(docs) {
        eprint!("{text}");
    }
}

/// A `SIGTERM` or `SIGINT` during `check-store` ends the check at its next
/// read of the store, which then exits 1 having written nothing. Watched on a
/// thread of its own, since the check itself is synchronous.
fn stop_on_signal() {
    // UNSUPERVISED: a one-shot watcher for a command that exits once the check
    // returns; if it died, the check would run on and a signal's default kill it.
    std::thread::spawn(|| {
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread().enable_all().build() else {
            return;
        };
        runtime.block_on(async {
            use tokio::signal::unix::{SignalKind, signal};
            let (Ok(mut term), Ok(mut interrupt)) =
                (signal(SignalKind::terminate()), signal(SignalKind::interrupt()))
            else {
                return;
            };
            tokio::select! {
                _ = term.recv() => {}
                _ = interrupt.recv() => {}
            }
            tracing::warn!("stop signal received; ending the check");
            kimmy_storage::request_open_stop();
        });
    });
}
