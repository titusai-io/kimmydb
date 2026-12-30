//! Node lifecycle: startup, serving, and graceful shutdown.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum_server::tls_rustls::RustlsConfig;
use kimmy_api::request_memory::HTTP2_REQUESTS;
use kimmy_auth::{JwkSet, OidcVerifier, TokenIssuer, UserStore};
use kimmy_storage::{Engine, RetentionPolicy};
use tracing::{debug, error, info, warn};

use crate::config::{AuthConfig, Config, OidcConfig};
use crate::connection_memory::{Connection, ConnectionMemory};
use crate::lifecycle;

/// Filename of the redb database inside the data directory.
const DATABASE_FILE: &str = "kimmy.redb";

/// Signing key used when authentication is disabled.
///
/// Named rather than inline so it is greppable: with auth off no token is ever
/// verified, and this value must never sign one that is. See `run`.
const THROWAWAY_SIGNING_KEY: &str = "insecure-no-auth-unused-signing-key";

/// The key tokens are signed with, or a refusal.
///
/// Split out of `run` so the decision can be tested without starting a server:
/// the case that matters is the one where the node must *not* start, and a test
/// that reached it through `run` would otherwise have to be a test that waits
/// for a server to fail to be born.
///
/// `Config::validate` already refuses auth-on-with-no-secret, so the error here
/// is unreachable through the CLI. It is a refusal rather than a `debug_assert`
/// because assertions are compiled out of the release build that ships, and
/// this is the line where a constant from the source would become a signing
/// key — anyone could then forge a token.
fn signing_key(auth: &AuthConfig) -> Result<String> {
    match &auth.jwt_secret {
        Some(secret) => Ok(secret.clone()),
        // With auth off no token is ever verified, so a throwaway key is
        // correct rather than a placeholder that might be mistaken for a secret.
        None if auth.insecure_no_auth => Ok(THROWAWAY_SIGNING_KEY.to_string()),
        None => anyhow::bail!(
            "authentication is enabled but no auth.jwt_secret is configured; refusing to sign \
             tokens with a constant compiled into the binary. Set KIMMY_JWT_SECRET."
        ),
    }
}

/// Say, once at startup and once when it is due, that a previous signing
/// secret is configured and when it can go.
///
/// The window (ADR-101) is meant to close: a previous secret verifies tokens
/// for as long as it is configured, and the moment it stops being useful is one
/// token lifetime after the rotation — every token it signed has expired by
/// then. This node cannot know when the rotation happened, only when *it*
/// started with the previous secret in place, so it counts from its own start.
/// That is exact for the common case (the rotation is the restart that brought
/// the new pair in) and conservative otherwise: a node restarted later in the
/// window warns later, never earlier. Nothing is persisted across restarts; the
/// reminder exists to be noticed, not to be relied on.
///
/// Two lines, deliberately: an `info` naming the deadline, so the operator who
/// just performed the rotation has a time to write down, and one `warn` when it
/// passes. Not repeated — a log that nags on a timer is a log that gets
/// filtered, and the summary line already says `jwt_previous_secret=set` on
/// every start.
fn remind_to_remove_previous_secret(ttl_secs: u64) {
    info!(
        remove_after_secs = ttl_secs,
        "a previous JWT signing secret is configured; every token it signed will have expired \
         one token lifetime from now, so remove KIMMY_JWT_PREVIOUS_SECRET after that"
    );
    // UNSUPERVISED: a reminder that warns once and stops. Its ending is the point, and a
    // panic in it must not stop a node that is otherwise serving.
    // The stop does not wait for it: it runs no storage step, so it is never
    // mid-poll when the runtime shuts down (see `start_and_serve`).
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(ttl_secs)).await;
        warn!(
            configured_for_secs = ttl_secs,
            "the previous JWT signing secret has outlived every token it signed; it still \
             verifies tokens while it is set, so remove KIMMY_JWT_PREVIOUS_SECRET and restart"
        );
    });
}

/// How often the certificate files are checked for a change.
///
/// A constant rather than configuration: a renewal lands weeks before expiry,
/// so a minute is far inside any window that matters, and SIGHUP already covers
/// "now". See ADR-049.
const CERT_POLL_INTERVAL: Duration = Duration::from_secs(60);

/// Start the node and serve until told to stop; `main` then ends the run
/// with [`conclude`].
///
/// The run's end is not recorded here. The exit marker says how a run ended
/// (ADR-147), and `exit = "shutdown"` means redb closed cleanly, which only
/// `main` can prove: the close must run on its own thread, after the runtime
/// has shut down, when nothing else holds the engine.
pub async fn run(config: Config) -> RunEnd {
    apply_test_clock_offset();
    let data_dir = config.storage.data_dir.clone();
    let mut end = RunEnd {
        outcome: Ok(()),
        engine: None,
        held: None,
        data_dir: data_dir.clone(),
        stop_by: None,
        writes_open: false,
        test_stop: None,
        opened: false,
    };
    if let Err(e) = std::fs::create_dir_all(&data_dir) {
        end.outcome = Err(anyhow::Error::new(e)
            .context(format!("creating data directory {}", data_dir.display())));
        return end;
    }
    // Held until the last marker is written. A directory another kimmyd
    // holds is left exactly as it is: no marker is read, set aside or written.
    end.held = match lifecycle::hold(&data_dir) {
        Ok(held) => held,
        Err(e) => {
            info!(error = %e, "exiting on an error");
            end.outcome = Err(e.into());
            return end;
        }
    };
    let opened = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // What a start that fails after the open needs to close the store as a stop
    // does: the engine, and the stop's announcement to the tasks it spawned.
    let engine_slot: Arc<std::sync::OnceLock<Arc<Engine>>> = Arc::default();
    let stop_slot: Arc<std::sync::OnceLock<Stop>> = Arc::default();
    let started = start_and_serve(
        config,
        Arc::clone(&opened),
        Arc::clone(&engine_slot),
        Arc::clone(&stop_slot),
    )
    .await;
    end.opened = opened.load(std::sync::atomic::Ordering::SeqCst);
    match started {
        Ok(served) => {
            end.stop_by = served.stop_by.get().copied();
            end.test_stop = served.test_stop;
            // Closed to writes as serving ended, at the signal or on an
            // error (`start_and_serve`): either way the engine is closed next,
            // and a commit must not land after the marker. Kept apart from the
            // outcome, so a serving error cannot hide it.
            let closed = served.closed;
            end.writes_open = closed.is_err();
            end.outcome = served.outcome.and(closed);
            end.engine = served.engine;
        }
        Err(e) => {
            end.outcome = Err(e);
            // A start that failed after it opened the store closes it as a stop
            // does: the tasks it spawned are told to stop, the engine is closed to
            // writes and kept for `conclude`, which closes it on this thread once
            // the runtime is down. Left to the runtime's shutdown, a task that
            // held the last reference ran on into the dying runtime, panicked on a
            // timer, and dropped the engine while unwinding, where redb skips its
            // close and the next start repairs a store nothing was wrong with.
            if let Some(engine) = engine_slot.get().cloned() {
                let writes_by = tokio::time::Instant::now() + WRITES_CLOSE_CAP;
                if let Some(stop) = stop_slot.get() {
                    stop.begin();
                    end.stop_by = stop.by.get().copied();
                }
                let closed = close_for_exit(&engine, WRITES_CLOSE_CAP);
                end.writes_open = closed.is_err();
                // The supervised tasks are waited for before the runtime is shut
                // down, within the window the close to writes has, as the stop
                // path does: a task inside a storage step runs on after an abort
                // until its next yield, and a timer it polls once the runtime has
                // begun to shut down panics. Only the engine's last holder
                // matters to the store, since `conclude` closes it, but a panic
                // is logged at ERROR and is not what a failed start should say.
                if let Some(stop) = stop_slot.get()
                    && !stop.shutdown.wait_stopped(writes_by).await
                {
                    warn!(
                        "background tasks were still stopping at the end of the failed start's \
                         window; left to the runtime"
                    );
                }
                end.engine = Some(engine);
            }
        }
    }
    end
}

/// A run that has returned from serving, for [`conclude`] to end.
pub struct RunEnd {
    /// `Ok` for a stop at the signal; otherwise what the run ended on.
    outcome: Result<()>,
    /// The engine, closed to writes: when the run got as far as serving, and
    /// when a start failed after it opened the store, which `run` then closes
    /// to writes as a stop does and `conclude` closes on its own thread.
    /// `None` only for a start that failed before the open.
    engine: Option<Arc<Engine>>,
    /// The data directory's hold, released after the last marker.
    held: Option<std::fs::File>,
    data_dir: std::path::PathBuf,
    /// When the stop's time runs out: [`STOP_BUDGET`] after the signal, or
    /// after serving failed.
    stop_by: Option<std::time::Instant>,
    /// A write was still in progress at [`WRITES_CLOSE_CAP`], whatever the
    /// run otherwise ended on: the engine is not closed.
    writes_open: bool,
    test_stop: Option<TestStop>,
    /// The start opened the store. With no engine handed back (the store opened
    /// and the start failed before an engine was kept, which nothing is known
    /// to do), `conclude` reads the header before calling the store closed.
    opened: bool,
}

/// From the signal, how long the stop has before the runtime is shut down
/// without waiting further for a thread still running: the drain
/// ([`DRAIN_TIMEOUT`]), closing the engine to writes ([`WRITES_CLOSE_CAP`]),
/// and two seconds for everything else to end.
const STOP_BUDGET: Duration = Duration::from_secs(22);

/// The least time the runtime's shutdown waits, however much of the budget
/// the drain and the close to writes used.
pub const RUNTIME_SHUTDOWN_FLOOR: Duration = Duration::from_secs(3);

/// How long the runtime's shutdown waits when a write was still in progress
/// at the cap (ADR-192): that write's thread is blocked, and the engine will
/// not be closed.
const WRITES_OPEN_SHUTDOWN: Duration = Duration::from_millis(100);

/// End a run: shut the runtime down within the stop's budget, close the
/// engine on this thread, and only then record how the run ended.
///
/// `exit = "shutdown"` is written only when redb closed cleanly: the engine
/// was taken here from its last owner and closed ([`Engine::close`]), and the
/// file's header then says so. A thread
/// still holding the engine at the deadline, such as a walk serving a peer or
/// the last checkpoint, a close that failed or did not end in time, or a write
/// still open at the cap means the next start
/// repairs the store; the marker then says `storage_not_closed` and why, and
/// the error returned is a [`StorageNotClosed`], which `main` exits 75 on.
pub fn conclude(end: RunEnd, runtime: tokio::runtime::Runtime) -> Result<()> {
    let RunEnd { outcome, engine, held, data_dir, stop_by, writes_open, test_stop, opened } = end;
    let now = std::time::Instant::now();
    let deadline = if writes_open {
        now + WRITES_OPEN_SHUTDOWN
    } else {
        stop_by.unwrap_or(now).max(now + RUNTIME_SHUTDOWN_FLOOR)
    };
    runtime.shutdown_timeout(deadline - now);

    let closed = match engine {
        _ if writes_open => Err(format!(
            "a write was still in progress {} s after the drain",
            WRITES_CLOSE_CAP.as_secs()
        )),
        // The store was opened and no engine was kept (nothing is known to
        // leave one out: `run` keeps the engine of a start that failed after
        // the open, and closes it below as a stop does). A thread may still
        // hold it past the runtime's shutdown; the header says which.
        None if opened => {
            match kimmy_storage::format::closed_cleanly(&data_dir.join(DATABASE_FILE)) {
                Ok(false) => Err("the start failed after it opened the store, and the store was \
                                  still open when the process stopped"
                    .to_string()),
                Ok(true) | Err(_) => Ok(()),
            }
        }
        None => Ok(()),
        Some(engine) => close_engine(engine, deadline, stop_by, test_stop),
    };
    let result = record_outcome(&data_dir, outcome, closed, held.is_some());
    drop(held);
    result
}

/// Hand the engine the join retention `R` a `field` collection created here takes (this member's
/// tombstone retention). Read at creation only: a collection carries its own value from then on,
/// the creator's.
fn apply_join_retention(engine: &Engine, storage: &crate::config::StorageConfig) {
    engine.set_default_join_retention(Duration::from_secs(storage.tombstone_retention_secs));
    // And the loss limits a `field` collection created here takes, from the same place and for the same reason: read
    // at creation only, then the creator's. Validation already refused any value outside the bounds.
    engine
        .set_default_loss_limits(kimmy_core::LossLimits {
            cap: u16::try_from(storage.loss_records_per_document).unwrap_or(u16::MAX),
            cut_bytes: storage.loss_value_cut_bytes,
        })
        .expect("the loss limits were validated when the configuration was loaded");
}

/// Hand the engine the clock skew bound (U1) from the configuration. Called once, right after the
/// open and before the cluster is started, so that no round, snapshot or push applies a remote
/// entry under the engine's 300 s default whatever the configuration says.
fn apply_clock_bound(engine: &Engine, storage: &crate::config::StorageConfig) {
    engine.set_max_clock_skew(Duration::from_secs(storage.max_clock_skew_secs));
}

/// Hand the engine the purge deferral from the configuration: how long after the register buries a physical its rows are left
/// alone, `server.request_timeout_secs` (ADR-272, decision 5), the longest a request that resolved the name before the swap can
/// still be reading it. This member's own, never a protocol constant.
fn apply_purge_deferral(engine: &Engine, server: &crate::config::ServerConfig) {
    engine.set_purge_deferral(Duration::from_secs(server.request_timeout_secs));
}

/// Take the engine from its last owner and close it, until `deadline`
/// ([`Engine::close`]); `Err` with the reason it could not be.
///
/// The runtime is down, so no task holds the engine, but a thread the
/// runtime stopped waiting for may, and so may one outside it for a moment
/// (the metrics exporter reads through a weak reference it upgrades). This
/// waits for the last of them until `deadline`, or a moment if that has
/// passed. `Arc::try_unwrap` succeeds only when this is the one strong
/// reference, atomically, so no other thread can be running the close, and
/// a `Weak` cannot bring one back once it has gone; on failure it hands the
/// reference back, so the next try keeps it. `Arc::into_inner` would give it
/// up, and the close would then run on whichever thread let go last, where
/// nothing could wait for it.
fn close_engine(
    engine: Arc<Engine>,
    deadline: std::time::Instant,
    stop_by: Option<std::time::Instant>,
    test_stop: Option<TestStop>,
) -> std::result::Result<(), String> {
    let until = deadline.max(std::time::Instant::now() + LAST_HOLDER_WAIT);
    let mut shared = engine;
    let engine = loop {
        match Arc::try_unwrap(shared) {
            Ok(engine) => break engine,
            Err(still) if std::time::Instant::now() < until => {
                shared = still;
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(_) => {
                let since = stop_by.map_or(String::new(), |by| {
                    let began = by.checked_sub(STOP_BUDGET).unwrap_or(by);
                    format!(" {} s after the stop began", began.elapsed().as_secs())
                });
                return Err(format!("the storage engine was still held by a thread{since}"));
            }
        }
    };
    // On a thread of its own, because it writes what no checkpoint holds yet, for as long as the disk takes, and a stop has a
    // deadline. A process that ends in the middle of it loses nothing: the next start applies the commit log (ADR-305).
    let (closed, is_closed) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("close".into())
        // UNSUPERVISED: waited for here, and ends with the process where that is given up.
        .spawn(move || {
            if let Some(TestStop::SlowClose(delay)) = test_stop {
                std::thread::sleep(delay);
            }
            let started = std::time::Instant::now();
            let result = engine.close();
            info!(elapsed_ms = started.elapsed().as_millis() as u64, "engine closed");
            let _ = closed.send(result.map_err(|e| e.to_string()));
        })
        .map_err(|e| format!("no thread to close the storage engine on: {e}"))?;
    let floor = std::time::Instant::now() + RUNTIME_SHUTDOWN_FLOOR;
    match is_closed.recv_timeout(until.max(floor) - std::time::Instant::now()) {
        Ok(result) => result,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(
            "the last checkpoint was not on the disk when the stop's time ran out; the next start applies the commit log"
                .into(),
        ),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            Err("the thread that closed the storage engine panicked".into())
        }
    }
}

/// How long the close waits for the engine's other holders when the stop's
/// deadline has already passed.
const LAST_HOLDER_WAIT: Duration = Duration::from_millis(200);

/// The run's storage was not closed cleanly, so the next start repairs it.
/// `main` exits [`kimmy_task::EXIT_UNCLEAN_SHUTDOWN`] on it.
#[derive(Debug)]
pub struct StorageNotClosed(pub String);

impl std::fmt::Display for StorageNotClosed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "exiting without closing the storage engine: {}", self.0)
    }
}

impl std::error::Error for StorageNotClosed {}

/// How long the embedding worker waits before retrying a storage error, and the
/// ceiling that wait doubles up to (ADR-184).
///
/// Short enough that a transient failure costs a few seconds of embedding, long
/// enough that a permanent one does not spin. The ceiling matters more than the
/// floor: a worker retrying for ever at a two-minute cadence leaves
/// `kimmy_task_retries_total` rising slowly, which is what the age series in the
/// follow-up reads as "no progress".
const EMBEDDING_RETRY_FIRST: Duration = Duration::from_secs(1);
const EMBEDDING_RETRY_MAX: Duration = Duration::from_secs(120);

/// How long the summary worker waits before retrying an unrecoverable loop error
/// in place under supervision (ADR-184, ADR-290).
const SUMMARY_RETRY_FIRST: Duration = Duration::from_secs(1);
const SUMMARY_RETRY_MAX: Duration = Duration::from_secs(120);

/// The drop purger's backoff after a chunk that failed with an error that is
/// not the storage engine's (an I/O error stops the process, ADR-188). The id
/// is back on its queue, so a retry loses nothing; the ceiling keeps a failure
/// that does not clear from spinning.
const DROP_PURGER_RETRY_FIRST: Duration = Duration::from_secs(1);
const DROP_PURGER_RETRY_MAX: Duration = Duration::from_secs(60);

/// A run that served, and how serving ended.
struct Served {
    /// `None` for a stop that ended the open itself: there is no engine to close.
    engine: Option<Arc<Engine>>,
    /// `Ok` for a stop at the signal; the error serving ended on otherwise.
    outcome: Result<()>,
    /// The close to writes, made the moment serving ended: `Err` when a
    /// write was still in progress at [`WRITES_CLOSE_CAP`].
    closed: Result<()>,
    /// Set when the stop began: see [`Stop::begin`].
    stop_by: Arc<std::sync::OnceLock<std::time::Instant>>,
    test_stop: Option<TestStop>,
}

/// The stop, announced once, at the signal or when serving fails.
#[derive(Clone)]
struct Stop {
    shutdown: kimmy_task::Shutdown,
    engine: Arc<Engine>,
    by: Arc<std::sync::OnceLock<std::time::Instant>>,
    /// The yield evaluator's handle, once it runs (ADR-213, section 6.18).
    evaluator: Arc<std::sync::OnceLock<kimmy_cluster::yielding::driver::EvaluatorHandle>>,
    /// Read by the evaluator's inputs: the stop has begun. An atomic, because the
    /// evaluator takes no lock a runtime task takes.
    stopping: Arc<std::sync::atomic::AtomicBool>,
}

impl Stop {
    /// Install the evaluator's handle, late in a start. **A stop that began
    /// before this froze nothing** (there was no handle to freeze), so the handle
    /// is frozen here when the stop is already under way: otherwise the evaluator
    /// would run through the stop and could publish a withdraw the stop's own
    /// freeze exists to prevent.
    fn attach_evaluator(&self, handle: kimmy_cluster::yielding::driver::EvaluatorHandle) {
        let _ = self.evaluator.set(handle.clone());
        std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
        if self.stopping.load(std::sync::atomic::Ordering::SeqCst) {
            handle.freeze();
        }
    }

    /// Announce the stop: to every supervised task, so one ending from here on
    /// is a stop rather than a death, and to the engine's walks. The stop's
    /// deadline is taken from the first call, so a second changes nothing.
    ///
    /// **The yield evaluator is frozen first**, at the stop's first signal and
    /// before `shutdown` is triggered for the supervised tasks (ADR-213, B9): from
    /// then on it makes no verdict, no transition and no publication, so the stall
    /// probe's own end is never read as "no wake" and a ring already at N - 1
    /// cannot enter during a stop. It is **not joined**: it holds no engine and no
    /// lock, and `freeze` unparks it, so it ends at once and the stop pays nothing.
    fn begin(&self) {
        // `stopping` is stored first, and the evaluator looked up after a full
        // fence, so a start that is still installing its evaluator
        // ([`Stop::attach_evaluator`]) sees one or the other: the handle here, or
        // the flag there. Neither order lets a freeze be missed.
        //
        // The two sides are a store-then-load pair that must not be reordered: this
        // one stores `stopping` and then loads `evaluator`, `attach_evaluator`
        // stores `evaluator` and then loads `stopping`, and the `SeqCst` fences
        // between each store and load are what forbid both loads seeing the old
        // value. Weaken either fence, or move the store below the load, and a stop
        // that lands while the evaluator is installed freezes nothing. A sequential
        // test cannot pin this; it is a race, which is why it is written down here.
        self.stopping.store(true, std::sync::atomic::Ordering::SeqCst);
        std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
        if let Some(evaluator) = self.evaluator.get() {
            evaluator.freeze();
        }
        let _ = self.by.set(std::time::Instant::now() + STOP_BUDGET);
        // Announced to the tasks first, so a task that sees its walk stop
        // finds the stop already begun, and ends rather than retries.
        self.shutdown.begin();
        self.engine.stop_walks();
    }
}

/// `KIMMY_TEST_CLOCK_OFFSET_SECS`: a signed number of seconds added to the physical clock the HLC and the clock bound read
/// (log timestamps do not), so that a lab can give one member of a throwaway cluster a wrong clock. Read once, before the store
/// is opened, so the epoch and every stamp are minted on the shifted clock. Inert unless set; says so at every start where it is.
fn apply_test_clock_offset() {
    let Ok(value) = std::env::var("KIMMY_TEST_CLOCK_OFFSET_SECS") else { return };
    let secs = kimmy_storage::parse_test_clock_offset_secs(&value);
    warn!(
        KIMMY_TEST_CLOCK_OFFSET_SECS = %value,
        recognised = secs.is_some(),
        "a test switch is set that shifts this node's physical clock on purpose, so its stamps and its clock bound are \
         off; unset KIMMY_TEST_CLOCK_OFFSET_SECS outside a test"
    );
    if let Some(secs) = secs {
        kimmy_storage::set_test_clock_offset_secs(secs);
    }
}

/// `KIMMY_TEST_STOP`: what a test asks of this run's stop.
///
/// **A test-only switch that is present in the shipped binary**, as
/// `KIMMY_TEST_KILL_TASK` is and for the same reason: the tests drive the
/// binary that ships and read its exit status and marker. Announced at `WARN`
/// on every start where it is set, and it acts only once the node is serving.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TestStop {
    /// `hold_engine`: a thread holds the engine, as a walk serving a peer
    /// does, and never lets go, so the stop cannot close the store.
    HoldEngine,
    /// `panic_in_write`: a task panics inside a write transaction, which
    /// leaves redb needing repair however cleanly the stop goes.
    PanicInWrite,
    /// `serve_error`: serving fails, with no signal.
    ServeError,
    /// `panic_in_run`: `node::run` panics once the node is serving, with a
    /// thread holding the engine as `hold_engine` does, so that only a
    /// bounded runtime shutdown lets the process end. The panic comes only
    /// after that thread is running with the engine.
    PanicInRun,
    /// `fail_start` or `fail_start:<ms>`: the start fails once its tasks are
    /// spawned, as a cluster port in use does. A thread holds the engine for
    /// `<ms>` (400 by default) and then panics, as a task does that runs on into
    /// a runtime that is shutting down, and a supervised task is inside a
    /// storage step that ends after the failure, then polls a timer. The store
    /// must be closed all the same, and no timer polled after the runtime has
    /// begun to shut down. Unlike the others this acts **before** the node
    /// serves, since it is a failed start.
    FailStart(Duration),
    /// `slow_close:<ms>`: the close waits this long before dropping the
    /// engine, so a test can see what waits for it.
    SlowClose(Duration),
    /// `slow_apply:<ms>`: each peer batch's apply waits this long inside its
    /// storage step, so a test can stop the node while a replication round
    /// is in one.
    SlowApply(Duration),
}

impl TestStop {
    fn parse(value: &str) -> Option<Self> {
        match value.split_once(':') {
            None if value == "hold_engine" => Some(Self::HoldEngine),
            None if value == "panic_in_write" => Some(Self::PanicInWrite),
            None if value == "serve_error" => Some(Self::ServeError),
            None if value == "panic_in_run" => Some(Self::PanicInRun),
            None if value == "fail_start" => Some(Self::FailStart(Duration::from_millis(400))),
            Some(("fail_start", ms)) => {
                ms.parse().ok().map(|ms| Self::FailStart(Duration::from_millis(ms)))
            }
            Some(("slow_close", ms)) => {
                ms.parse().ok().map(|ms| Self::SlowClose(Duration::from_millis(ms)))
            }
            Some(("slow_apply", ms)) => {
                ms.parse().ok().map(|ms| Self::SlowApply(Duration::from_millis(ms)))
            }
            _ => None,
        }
    }
}

/// A run whose stop came before it served: the listener ends, the store (if it
/// was opened) is closed to writes, and the run concludes as a clean stop.
async fn ended_before_serving(
    serving: ServerTask,
    engine: Option<Arc<Engine>>,
    stop_by: Arc<std::sync::OnceLock<std::time::Instant>>,
) -> Served {
    let _ = stop_by.set(std::time::Instant::now() + STOP_BUDGET);
    let outcome = match tokio::time::timeout(Duration::from_secs(2), serving).await {
        Ok(Ok(connections)) => {
            let _ = tokio::time::timeout(Duration::from_secs(2), connections).await;
            Ok(())
        }
        Ok(Err(e)) => Err(e),
        Err(_) => Ok(()),
    };
    let closed = match &engine {
        Some(engine) => close_for_exit(engine, WRITES_CLOSE_CAP),
        None => Ok(()),
    };
    Served { engine, outcome: outcome.context("serving"), closed, stop_by, test_stop: None }
}

/// A failure before the store was opened, which `record_outcome` needs to tell
/// from one after it: with no hold on the data directory, such a start cannot
/// know the directory is its own, and writes nothing into it.
#[derive(Debug)]
struct BeforeOpen;

impl std::fmt::Display for BeforeOpen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the start failed before the store was opened")
    }
}

/// Says, once per 30 s per phase, that the store is still opening, with the
/// phase's age: what makes an open that hangs visible in the log (ADR-198).
struct OpenWatch {
    last: Option<(kimmy_storage::OpenPhase, u64)>,
}

impl OpenWatch {
    const EVERY: Duration = Duration::from_secs(30);

    fn due(&mut self, open: &kimmy_storage::OpenSnapshot) -> bool {
        let slot = open.phase_age.as_secs() / Self::EVERY.as_secs();
        if slot == 0 || self.last == Some((open.phase, slot)) {
            return false;
        }
        self.last = Some((open.phase, slot));
        true
    }
}

/// What a start does about the catching-up marker and the replay of its own
/// origin (ADR-202).
#[derive(Debug, PartialEq, Eq)]
struct StartPlan {
    /// Write `seeded_empty`: the store is new, and the seeds name another member.
    mark_seeded_empty: bool,
    /// Drop a marker left behind: there is nobody to catch up from. By the configuration alone;
    /// [`start_discards`] holds it against what the open store says.
    discard_marker: bool,
    /// Ask each peer, once, what it holds of this member's own origin. **Whenever
    /// clustering is on**, whether or not the seeds name another member: a node
    /// whose static seeds name only itself can still have SWIM peers, and a lost
    /// write is found by the replay, which marks the member then.
    arm_replay: bool,
    /// Drop a replay floor left behind: clustering is off.
    forget_replay: bool,
}

/// Whether the start drops the marker its plan would drop, decided once the store is open
/// (ADR-274). Where this member has a membership, only for an epoch that has met no peer and that
/// no guard has to decide: a restore's or a rewind's is decided at its guard's pass, and a member
/// that has met a peer is not alone by its own record. Without a membership there is no guard,
/// and the plan decides.
fn start_discards(plan: &StartPlan, membership: bool, met: bool, guarded: bool) -> bool {
    plan.discard_marker && (!membership || (!met && !guarded))
}

fn start_plan(clustered: bool, seeds_name_another: bool, store_existed: bool) -> StartPlan {
    if !clustered {
        return StartPlan {
            mark_seeded_empty: false,
            discard_marker: true,
            arm_replay: false,
            forget_replay: true,
        };
    }
    StartPlan {
        mark_seeded_empty: seeds_name_another && !store_existed,
        discard_marker: !seeds_name_another,
        arm_replay: true,
        forget_replay: false,
    }
}

/// `KIMMY_TEST_FAIL_STORAGE`, armed on the first request the router answers
/// 200, not at the swap: the tasks spawned before it have been committing since
/// they started (the embedding worker's position, the first backfill), so a
/// switch armed at the swap took whichever of them committed first, and the
/// node exited before it answered. The name is checked now, so a bad one is
/// said at the start, and nothing is armed.
fn arm_storage_switch_when_serving(
    front: &crate::front::Front,
    engine: &Arc<Engine>,
    call: String,
) -> bool {
    if !Engine::names_a_test_storage_failure(&call) {
        warn!(
            KIMMY_TEST_FAIL_STORAGE = %call,
            "the storage test switch names no backend call, so nothing will happen; the names \
             are read, write, sync_data, set_len, len, wal_write and wal_sync"
        );
        return false;
    }
    // A weak reference: a front that never answers 200 must not hold the
    // engine open past the node's close.
    let engine = Arc::downgrade(engine);
    front.on_first_ok(move || {
        if let Some(engine) = engine.upgrade() {
            engine.arm_test_storage_failure(&call);
        }
    });
    true
}

/// How the store is opened on a member with `memory`: its page cache, and beside that what may be held for the database file
/// on a slow disk (ADR-334).
fn store_options(page_cache: usize, memory: &crate::aggmem::Memory) -> kimmy_storage::OpenOptions {
    let held = crate::cachemem::held_for_the_file(memory);
    kimmy_storage::OpenOptions::new()
        .cache_bytes(page_cache)
        .held_for_the_file(usize::try_from(held).unwrap_or(usize::MAX))
}

async fn start_and_serve(
    config: Config,
    opened: Arc<std::sync::atomic::AtomicBool>,
    engine_kept: Arc<std::sync::OnceLock<Arc<Engine>>>,
    stop_kept: Arc<std::sync::OnceLock<Stop>>,
) -> Result<Served> {
    std::fs::create_dir_all(&config.storage.data_dir).with_context(|| {
        format!("creating data directory {}", config.storage.data_dir.display())
    })?;

    // Node identity lives inside the database file rather than beside it, so
    // that copying or restoring the file carries the identity with it. That
    // matters because the id is the tiebreak half of every write's stamp — a
    // node that forgets it becomes a stranger to its own prior writes.
    let path = config.storage.data_dir.join(DATABASE_FILE);
    // Read before the engine opens, because opening creates the database
    // file, and a database with no marker beside it is what an unclean exit
    // looks like (ADR-147). Announced after the banner below.
    let previous = lifecycle::previous_run(&config.storage.data_dir, &path);

    // The HTTP port is bound before the store is opened (ADR-198), so that an
    // open of minutes answers `/healthz` and says on `/readyz` what it is
    // doing instead of being a port nothing listens on. The signal handler is
    // installed with it, so a stop asked for during the open is heard (the
    // process is PID 1 in its container, and a signal to PID 1 with no handler
    // is ignored until the supervisor's kill). After `previous_run`, which
    // reads and sets aside the last run's verdict from files alone, so a bind
    // that fails is a failed start that inherits it like any other.
    // Before the first task is spawned, the listener's included: a supervised
    // death needs somewhere to record itself, and a panic anywhere needs to
    // reach the structured log rather than bare stderr (ADR-184).
    if !crate::supervision::install(config.storage.data_dir.clone()) {
        anyhow::bail!("the supervision hooks were installed twice; this is a programming error");
    }
    let early = EarlySignal::install();
    // A start that fails before it opens the store still says what it
    // inherited: the last run's verdict was set aside above, and the failed
    // start carries it on (`lifecycle::record`); the line an operator looks for
    // is written here, since the banner it normally follows is not reached.
    let failed_before_open = |e: anyhow::Error| {
        lifecycle::announce(&config.storage.data_dir, &previous);
        e.context(BeforeOpen)
    };
    // The off switch and the test switches (ADR-213): environment only, and a value
    // that is not understood refuses the start, before anything is bound or opened,
    // so a typo cannot silently leave yielding on.
    let yield_enabled = crate::yielding::ownership_yield_from_env()
        .map_err(|e| failed_before_open(anyhow::anyhow!(e)))?;
    let test_switches = crate::yielding::TestSwitches::from_env()
        .map_err(|e| failed_before_open(anyhow::anyhow!(e)))?;
    test_switches.arm_at_start();
    // Whether this start begins in probation: read before the store opens, because
    // the open rewrites the format sidecar the decision compares the start record
    // with (ADR-213, C4).
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let (probation, probation_inputs) =
        crate::probation::decide_for_start(&config.storage.data_dir, &path, &previous, now_ms);
    // Loaded before binding, so a bad certificate is a startup failure rather
    // than a handshake error for whoever connects first.
    let tls = load_tls(&config).await.map_err(failed_before_open)?;
    let listener = tokio::net::TcpListener::bind(config.server.bind)
        .await
        .with_context(|| format!("binding {}", config.server.bind))
        .map_err(failed_before_open)?;
    // Before the first connection is accepted, which takes it from the listener.
    let memory = crate::aggmem::detect_system();
    let backlog = crate::backlog::of(&memory, config.caches(&memory).pages.bytes);
    if let Err(error) = crate::backlog::bound(&listener, backlog) {
        warn!(%error, "what the system keeps for a client that does not read has no bound");
    }
    let local = listener.local_addr().unwrap_or(config.server.bind);
    let front = crate::front::Front::new();
    // Filled once the engine and the metrics exist: the drain deadline's hook
    // and the accept-error counter.
    let engine_slot: Arc<std::sync::OnceLock<Arc<Engine>>> = Arc::default();
    let accept_slot: AcceptErrorSlot = Arc::default();
    // The buffers of the connections have a part of what the bodies of requests may take.
    let memory = crate::aggmem::detect_system();
    let share = crate::aggmem::merge_state_share(&memory, config.caches(&memory).pages.bytes);
    let serving = ServerTask::start(serve(
        (listener, ConnectionMemory::of(share)),
        front.clone(),
        tls.clone(),
        early.wait(),
        DRAIN_TIMEOUT,
        {
            let engine_slot = Arc::clone(&engine_slot);
            // At the drain deadline, a request that commits in more than one
            // transaction stops before its next one (ADR-192): not at the
            // signal, so one that can finish inside the drain does. A request
            // running synchronous work (a pipeline, a scan) under the request
            // deadline ends at its next check too (ADR-266), so that no thread
            // holds the engine past the drain and the close finds it free.
            move || {
                kimmy_core::deadline::stop_requests();
                if let Some(engine) = engine_slot.get() {
                    engine.set_stopping();
                }
            }
        },
        Arc::clone(&accept_slot),
    ));
    info!(bind = %local, "HTTP listener bound; the store is opening, and only /healthz and /readyz answer until it is up");
    // A phase that lasts is said, every 30 s, with its age.
    // UNSUPERVISED: a watcher whose end is the open's; it has nothing to
    // restart and holds no engine.
    tokio::spawn({
        let engine_slot = Arc::clone(&engine_slot);
        async move {
            let mut watch = OpenWatch { last: None };
            while engine_slot.get().is_none() && !kimmy_storage::open_stop_requested() {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let open = kimmy_storage::open_snapshot();
                if watch.due(&open) {
                    warn!(
                        phase = open.phase.label(),
                        phase_age_secs = open.phase_age.as_secs(),
                        done = open.done,
                        total = open.total,
                        "the store is still opening"
                    );
                }
            }
        }
    });
    // The catching-up marker (ADR-202). After the bind, so a start that cannot
    // bind leaves none, and before the open, which creates the store: whether it
    // existed is read here. A member that creates its store in a cluster it has
    // seeds for is fresh, and cannot tell "the first node of a new cluster" from
    // "a wiped member of an old one"; it is marked until it has caught up. Seeds
    // that name only itself name nobody to catch up from, and do not count.
    let store_existed = path.exists();
    let catch_up = kimmy_storage::blocking(|| {
        kimmy_cluster::catchup::CatchUp::open(
            &config.storage.data_dir,
            Duration::from_secs(config.cluster.catch_up_wait_secs),
        )
    });
    let plan = start_plan(
        config.cluster.enabled,
        kimmy_cluster::names_another_member(&config.cluster.seeds, config.cluster.bind),
        store_existed,
    );
    // The replay floor is written right after the open, from the position the
    // store has then. A path that can never take it is refused here, with
    // nothing written and the store not opened, like a marker that cannot be
    // written.
    if plan.arm_replay {
        kimmy_storage::blocking(|| {
            kimmy_cluster::catchup::check_replay_floor_writable(&config.storage.data_dir)
        })
        .context("the replay floor cannot be written")
        .map_err(failed_before_open)?;
    }
    if plan.forget_replay {
        catch_up.forget_replay();
    }
    if plan.mark_seeded_empty {
        catch_up
            .mark(kimmy_cluster::CatchUpReason::SeededEmpty)
            .context("writing the catching-up marker")
            .map_err(failed_before_open)?;
        // This run created the store: it has no history of its own origin to
        // have lost, which the clear's owed hold reads (ADR-212).
        catch_up.note_store_created_this_run();
    }
    // A test switch that makes the open last: the store opens only after this
    // many seconds, so a test can see what a node answers while it opens, and
    // stop one. In the shipped binary like the other switches, and announced.
    if let Ok(value) = std::env::var("KIMMY_TEST_OPEN_DELAY_SECS") {
        let secs = value.parse::<u64>().ok();
        warn!(
            KIMMY_TEST_OPEN_DELAY_SECS = %value,
            recognised = secs.is_some(),
            "a test switch is set that delays the opening of the store on purpose; unset \
             KIMMY_TEST_OPEN_DELAY_SECS outside a test"
        );
        if let Some(secs) = secs {
            kimmy_storage::set_open_phase(kimmy_storage::OpenPhase::Opening);
            let until = std::time::Instant::now() + Duration::from_secs(secs);
            while std::time::Instant::now() < until && !kimmy_storage::open_stop_requested() {
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
    // How large the page cache and the graph cache may grow, unset from the memory the process
    // runs under (ADR-316), and the line says from what. Neither is taken at once.
    let memory = crate::aggmem::detect_system();
    let caches = config.caches(&memory);
    info!(
        page_cache_bytes = caches.pages.bytes,
        graph_cache_bytes = caches.graphs.bytes,
        page_cache_source = %caches.pages.source,
        graph_cache_source = %caches.graphs.source,
        "{}",
        caches.describe()
    );
    let page_cache = usize::try_from(caches.pages.bytes).unwrap_or(usize::MAX);
    // The live counts and the digests are rebuilt, whatever their marks say,
    // unless the previous run is shown to have kept them current (B3 design
    // 2.1): the marker cannot be trusted alone, so this only asks the open to
    // delete the marks as its very first write, and the store carries the
    // decision from there.
    let mut options = store_options(page_cache, &memory);
    if lifecycle::digest_rebuild_forced(&previous) {
        options =
            options.force_rebuild("the previous run cannot be shown to have kept the digests");
    }
    // The lab's loss of one replicated entry, armed from the environment (a build with the
    // `lab-hooks` feature only).
    #[cfg(feature = "lab-hooks")]
    kimmy_storage::lab_hooks::arm_from_env();
    let engine = match crate::allocator::on_a_thread_that_ends(|| {
        Engine::open_with(&path, &options)
    })? {
        Ok(engine) => {
            // The open returns only after a forced rebuild has run to its end
            // (a stop ends it with `Stopping`): from here an exit of this run
            // no longer passes the decision to force on.
            lifecycle::rebuilt(&config.storage.data_dir);
            opened.store(true, std::sync::atomic::Ordering::SeqCst);
            let engine = Arc::new(engine);
            // Kept for `run` from the moment the store is open, so that whatever
            // fails after it closes the store as a stop does: opened implies
            // kept, with no gap between.
            let _ = engine_kept.set(Arc::clone(&engine));
            engine
        }
        // A stop asked for during a migration ends the open at a safe point,
        // between two of its one-commit steps. That is the stop being honoured,
        // not a failed start: it concludes as a clean shutdown with no engine,
        // and the next start resumes from the migration's markers (ADR-198).
        Err(kimmy_storage::StorageError::Stopping(_)) if early.signalled() => {
            info!(
                "a stop was asked for while the store was opening, and the open ended at a safe \
                 point; stopping without serving"
            );
            return Ok(ended_before_serving(serving, None, Arc::default()).await);
        }
        Err(e) => {
            return Err(
                anyhow::Error::new(e).context(format!("opening database {}", path.display()))
            );
        }
    };
    let held = engine.may_hold_for_the_file();
    info!(
        limit_bytes = held,
        source = %memory.origin,
        "database file memory: up to {held} bytes are held until the disk has them (of {}, {} bytes)",
        memory.origin,
        memory.bytes
    );
    // The mistaken-restore guard (ADR-274) runs on an epoch that has completed no handshake and
    // did not found its store (a restore's, a rewind's), where there is a membership to ask. Its
    // hold is taken here, as soon as the store can say so: before the catching-up state reaches
    // the API and before any task that does owner work exists. Until the guard passes the member
    // refuses its clients and does no owner work. `spawn_cluster` reads the decision from the
    // hold, so there is one.
    if config.cluster.enabled && config.cluster.membership && engine.needs_restore_guard() {
        catch_up.hold_for_guard();
    }
    if start_discards(
        &plan,
        config.cluster.enabled && config.cluster.membership,
        engine.has_met_a_peer(),
        engine.needs_restore_guard(),
    ) {
        catch_up.discard_when_standalone();
    }
    // The replay of the member's own origin is armed before this run writes
    // anything: the position the store has now is the one it can have lost writes
    // above (ADR-202).
    if plan.arm_replay {
        // What a peer keeps of the oplog bounds what a replay can read back.
        let retention = (config.storage.gc_interval_secs > 0)
            .then(|| Duration::from_secs(config.storage.oplog_retention_secs));
        catch_up
            .arm_replay(engine.own_position_at_open(), retention)
            .context("writing the replay floor")?;
        // A write of this member's own that is already held parked: gated and marked from the
        // start, and a start that cannot write the mark does not go on (ADR-212, amended).
        if !engine.own_parked_events().context("reading this member's parked writes")?.is_empty() {
            catch_up
                .park_made(std::time::Instant::now())
                .context("writing the catching-up marker for a parked write")?;
        }
    }
    // Pay any vectors owed by a prior point-in-time rewind after `arm_replay` (so the replay floor
    // was captured before these empty sets are written) and before anything is served.
    engine.pay_vectors_owed().context("paying vectors owed after point-in-time rewind")?;
    engine.set_multi_chunk_docs(config.storage.multi_chunk_docs);
    apply_clock_bound(&engine, &config.storage);
    apply_purge_deferral(&engine, &config.server);
    apply_join_retention(&engine, &config.storage);
    // Validation already refused anything else; fallback matches the default
    // class (`coalesced`, ADR-291).
    let class = kimmy_storage::DurabilityClass::parse(&config.storage.durability)
        .unwrap_or(kimmy_storage::DurabilityClass::Coalesced);
    engine.set_durability(class, Duration::from_millis(config.storage.commit_coalesce_ms));
    // Version and commit together, because during a rolling upgrade or an
    // incident the question is "which build is this exactly", and a version
    // number alone does not answer it between releases.
    info!(
        node = %engine.node_id(),
        version = kimmy_core::build::VERSION,
        commit = kimmy_core::build::COMMIT,
        "starting kimmyd"
    );
    // The resource's `service.instance.id` is this process's, made before the
    // store was open: this is where it meets the node id.
    if let Some(instance) = crate::logging::service_instance_id() {
        info!(service_instance_id = instance, node = %engine.node_id(), "telemetry instance");
    }
    info!("{}", config.summary());

    // After the banner, so the line an operator is sent to look for sits
    // under the identity of the run that is reporting it.
    lifecycle::announce(&config.storage.data_dir, &previous);
    crate::probation::announce(&probation, &probation_inputs);

    // The storage engine's: an I/O error leaves it serving nothing, so the
    // process stops to be restarted (ADR-188). Installed as soon as there is an
    // engine; a failure during the open itself fails the start instead.
    if !crate::supervision::install_storage_reaction(&engine, config.storage.data_dir.clone()) {
        anyhow::bail!("the storage reaction was installed twice; this is a programming error");
    }
    // Announced at the signal, before anything drains, so that a supervised
    // task ending during the drain is a stop rather than a death.
    let shutdown = kimmy_task::Shutdown::new();
    let stop = Stop {
        shutdown: shutdown.clone(),
        engine: Arc::clone(&engine),
        by: Arc::default(),
        evaluator: Arc::default(),
        stopping: Arc::default(),
    };
    let _ = engine_slot.set(Arc::clone(&engine));
    // For `run`, which tells the tasks to stop if this start fails below.
    let _ = stop_kept.set(stop.clone());
    // The stop is announced at the signal, before anything drains, so that a
    // supervised task ending during the drain is a stop rather than a death.
    // A signal that came during the open announces here, at once.
    early.on_signal({
        let stop = stop.clone();
        move || stop.begin()
    });
    spawn_checkpointer(Arc::clone(&engine), shutdown.clone())?;
    if early.signalled() {
        // A stop asked for while the store opened: the open finished (or was
        // stopped at a safe point), and the node stops without serving, with a
        // clean marker. Nothing else has been started.
        info!("a stop was asked for while the store was opening; stopping without serving");
        return Ok(ended_before_serving(serving, Some(engine), Arc::clone(&stop.by)).await);
    }
    // The containment file's rule at a start (ADR-274): a store below its floor, or on the epoch
    // the guard halted, is halted before anything is served or written. A file that cannot be read
    // refuses the start.
    if let Err(e) = kimmy_storage::blocking(|| {
        kimmy_cluster::containment::apply_marker_at_start(&engine, &config.storage.data_dir)
    }) {
        return Err(anyhow::Error::new(e).context("reading the containment file"));
    }
    // A halted host (its halt row names its own epoch, or the rule above just halted it) leaves the
    // ordinary start right after the state and the router are built: it serves its probes and its
    // scrape and nothing else.
    let halted_start = engine.halted().is_some();
    // Flipped only now, after the check above, so that the phase an operator reads
    // and the stage the stop path judges agree: a stop that came before this point
    // is a stop during the open and is reported as one, and `starting` on `/readyz`
    // means a stop from here on is a stop while the node starts.
    kimmy_storage::set_open_phase(kimmy_storage::OpenPhase::Starting);

    // A test switch that makes the start after the open last, so a test can
    // stop a node in the phase `starting`. Announced like the others.
    if let Ok(value) = std::env::var("KIMMY_TEST_START_DELAY_SECS") {
        let secs = value.parse::<u64>().ok();
        warn!(
            KIMMY_TEST_START_DELAY_SECS = %value,
            recognised = secs.is_some(),
            "a test switch is set that delays the end of the start on purpose; unset \
             KIMMY_TEST_START_DELAY_SECS outside a test"
        );
        if let Some(secs) = secs {
            tokio::time::sleep(Duration::from_secs(secs)).await;
        }
    }

    // A test switch that stops a background task on purpose. It is in the
    // shipped binary so that the tests drive the binary that ships, so every
    // start where it is set says so — it must not be able to sit on unnoticed in
    // a deployment.
    // The same for the storage switch, which fails one backend call once the
    // node is serving (ADR-188).
    let fail_storage = std::env::var("KIMMY_TEST_FAIL_STORAGE").ok();
    if let Some(call) = &fail_storage {
        warn!(
            KIMMY_TEST_FAIL_STORAGE = %call,
            "a test switch is set that fails a storage call on purpose, which stops this node; \
             unset KIMMY_TEST_FAIL_STORAGE outside a test"
        );
    }
    let test_stop = std::env::var("KIMMY_TEST_STOP").ok().map(|value| {
        let parsed = TestStop::parse(&value);
        warn!(
            KIMMY_TEST_STOP = %value,
            recognised = parsed.is_some(),
            "a test switch is set that acts on this node's stop, fails its start after the \
             open (fail_start), or with slow_apply slows every apply of a peer's batch \
             for the whole run, on purpose; unset KIMMY_TEST_STOP outside a test"
        );
        parsed
    });
    let test_stop = test_stop.flatten();
    let walk_row_delay = std::env::var("KIMMY_TEST_WALK_ROW_MS").ok().map(|value| {
        let parsed = value.parse::<u64>().ok().map(Duration::from_millis);
        warn!(
            KIMMY_TEST_WALK_ROW_MS = %value,
            recognised = parsed.is_some(),
            "a test switch is set that slows every walk of the store on purpose; unset \
             KIMMY_TEST_WALK_ROW_MS outside a test"
        );
        parsed
    });
    let page_read_delay = std::env::var("KIMMY_TEST_PAGE_READ_MS").ok().map(|value| {
        let parsed = value.parse::<u64>().ok().map(Duration::from_millis);
        warn!(
            KIMMY_TEST_PAGE_READ_MS = %value,
            recognised = parsed.is_some(),
            "a test switch is set that slows every page the storage backend reads on purpose; \
             unset KIMMY_TEST_PAGE_READ_MS outside a test"
        );
        parsed
    });
    // The budget a window served to a peer gets (ADR-194), smaller so a test
    // of a real node can see a drain in a known number of partial windows.
    let serve_walk = ["KIMMY_TEST_SERVE_WALK_ROWS", "KIMMY_TEST_SERVE_WALK_MS"].map(|name| {
        std::env::var(name).ok().map(|value| {
            let parsed = value.parse::<u64>().ok();
            warn!(
                switch = name,
                value = %value,
                recognised = parsed.is_some(),
                "a test switch is set that changes the budget of every window this node serves \
                 and every schema-change push it makes, on purpose; unset it outside a test"
            );
            parsed
        })
    });
    // Every served window read by the linear walk, so one binary can be timed
    // on both paths (ADR-197).
    let serve_walk_path = std::env::var("KIMMY_TEST_SERVE_WALK_PATH").ok().map(|value| {
        let linear = value == "linear";
        warn!(
            switch = "KIMMY_TEST_SERVE_WALK_PATH",
            value = %value,
            recognised = linear || value == "keys",
            "a test switch is set that chooses how every window this node serves is read, on \
             purpose; unset it outside a test"
        );
        linear
    });
    let vector_min_index = std::env::var("KIMMY_TEST_VECTOR_MIN_INDEX").ok().and_then(|value| {
        let parsed = value.parse::<usize>().ok().filter(|&n| n > 0);
        warn!(
            KIMMY_TEST_VECTOR_MIN_INDEX = %value,
            recognised = parsed.is_some(),
            "a test switch is set that overrides the vector index build threshold on purpose; \
             unset KIMMY_TEST_VECTOR_MIN_INDEX outside a test"
        );
        parsed
    });
    if let Some(what) = kimmy_task::test_kill_requested() {
        // The line says what is set, and the value says what it will do -- which
        // may be nothing. The prefix used to promise "will stop a background
        // task ... and this node will then exit" and then append "-- malformed,
        // so nothing will happen", contradicting itself in one line.
        warn!(
            KIMMY_TEST_KILL_TASK = %what,
            "a test switch is set that acts on a background task on purpose; unset \
             KIMMY_TEST_KILL_TASK outside a test"
        );
    }

    test_switches.announce();

    if config.auth.insecure_no_auth {
        warn!("authentication is DISABLED; every request runs with full privileges");
    } else if !halted_start {
        bootstrap_users(&engine, &config)?;
    }

    let secret = signing_key(&config.auth)?;
    // The previous secret only means anything while tokens are verified; with
    // auth off nothing is, and validation did not look at it either.
    let previous = if config.auth.insecure_no_auth {
        None
    } else {
        config.auth.jwt_previous_secret.as_deref()
    };
    let tokens = TokenIssuer::with_previous(&secret, previous, config.auth.token_ttl_secs)
        .context("configuring the token issuer")?;
    if tokens.has_previous_secret() {
        remind_to_remove_previous_secret(config.auth.token_ttl_secs);
    }

    // With auth off there is no login to brute-force and every request is a
    // superuser anyway, so a limiter would only be an obstacle to the local
    // development the flag exists for.
    let limits = if config.auth.insecure_no_auth {
        kimmy_api::RateLimits::disabled()
    } else {
        config.server.rate_limit.build()
    };

    // Set before anything can be authorized, so no decision escapes the mode
    // an operator configured.
    let audit = kimmy_api::AuditMode::parse(&config.audit.mode)
        .map_err(|e| anyhow::anyhow!("audit.{e}"))?;
    kimmy_api::audit::set_mode(audit);
    info!(mode = audit.name(), "audit logging");

    // Beside the audit mode, and process-global for the same reason: it is a
    // property of the deployment rather than of a request, and threading it
    // through every extractor would put a configuration parameter in the
    // signature of code that has no other reason to know about configuration.
    // Set before anything can be served, so no span escapes carrying a name
    // the operator did not ask to publish (ADR-068).
    kimmy_api::telemetry::set_include_names(config.telemetry.include_names);

    let egress = kimmy_api::egress::EgressPolicy::new(
        kimmy_api::egress::WEBHOOKS,
        config.webhooks.allowed_hosts.clone(),
    );
    // What an embedding provider may be handed and where it may be sent
    // (ADR-115). One policy, built once, held by the API for configure time
    // and searches and by the worker for documents, so the two cannot
    // disagree about a configuration. Validation already refused a policy
    // that could not be built; this cannot fail on a configuration that
    // passed it.
    let providers = config.vector.provider_policy().context("building the provider policy")?;
    if providers.locked() || !providers.profiles().is_empty() {
        info!(
            endpoints_locked = providers.locked(),
            profiles = providers.profiles().len(),
            "embedding provider policy"
        );
    }
    let summary_policy =
        config.summary.summary_policy().context("building the summary provider policy")?;
    if summary_policy.locked() || !summary_policy.profiles().is_empty() {
        info!(
            endpoints_locked = summary_policy.locked(),
            profiles = summary_policy.profiles().len(),
            "summary provider policy"
        );
    }
    let state = kimmy_api::state_with_all_policies(
        Arc::clone(&engine),
        tokens,
        config.auth.insecure_no_auth,
        limits,
        egress,
        providers.clone(),
        summary_policy.clone(),
    )
    .context("building the API state")?;
    let summary_require_majority = config
        .summary
        .effective_require_majority(config.cluster.enabled, config.cluster.membership);
    if config.summary.worker_enabled
        && config.summary.require_majority.is_none()
        && config.cluster.enabled
        && !config.cluster.membership
    {
        warn!(
            "summary.require_majority is unset while cluster.membership = false; majority-visibility \
             spend guard is inactive on this node because SWIM peer liveness is unavailable \
             (set summary.require_majority = false to silence this warning, or enable cluster.membership)"
        );
    }
    state.set_summaries_off(!config.summary.worker_enabled);
    state.set_summary_majority(summary_require_majority, config.cluster.expected_members);
    // Before any task that reads it is spawned: expiry and the dispatcher take the
    // marker from the state when they start.
    state.set_catch_up(Arc::clone(&catch_up));

    // The yield evaluator's pieces (ADR-213), built before anything sends a block:
    // with probation its start decision (every class stalled, the yield bits set)
    // is published here, so the very first block this process sends already yields.
    // The thread that ticks it starts below, once the classes it judges exist.
    let cells = crate::yielding::Cells::new();
    let published = Arc::new(kimmy_cluster::yielding::Published::default());
    let eval_clock = Arc::new(kimmy_cluster::yielding::driver::RealClock::new());
    let timings = kimmy_cluster::yielding::Timings::scaled(test_switches.scale.unwrap_or(1));
    let mut eval_config = kimmy_cluster::yielding::Config::new(engine.node_id());
    eval_config.enabled = yield_enabled;
    eval_config.timings = timings;
    eval_config.ttl_interval = Duration::from_secs(config.storage.ttl_interval_secs.max(1));
    eval_config.probation = probation.probation;
    // A class switched off, or whose worker does not beat yet, does not start in
    // probation: it could never leave it.
    eval_config.off = kimmy_cluster::PerClass {
        ttl: config.storage.ttl_interval_secs == 0,
        webhooks: false,
        embeddings: !config.vector.worker_enabled || !crate::yielding::EMBEDDINGS_INSTRUMENTED,
        summaries: !config.summary.worker_enabled || !crate::yielding::SUMMARIES_INSTRUMENTED,
    };
    crate::yielding::announce(yield_enabled, probation.probation, &timings);
    let prepared =
        kimmy_cluster::yielding::driver::prepare(eval_config, eval_clock.as_ref(), &published);
    let ttl_holders: Arc<arc_swap::ArcSwap<Vec<kimmy_core::CollectionId>>> = Arc::default();
    let facts_hook = crate::yielding::FactsHook {
        published: Arc::clone(&published),
        clock: Arc::clone(&eval_clock),
        e: timings.e,
        ttl_holders: Arc::clone(&ttl_holders),
    };
    state.metrics.set_yield_handle(Arc::new(kimmy_api::yielding::YieldHandle {
        published: Arc::clone(&published),
        cells: cells.0,
        clock: Arc::clone(&eval_clock),
        e: timings.e,
        enabled: yield_enabled,
        probation: probation.probation,
    }));
    // This process's random id, which the block carries and the start record keeps.
    let boot = uuid::Uuid::new_v4();

    // Where a local token may be minted from (ADR-100). Validation already
    // refused an unknown name and `disabled` without a provider; this is the
    // line that makes the mode true, said out loud whenever it is not the
    // default, because the failure it produces — a 403 or 404 from login — is
    // one an operator will otherwise go looking for in the wrong place.
    let local_login = config.auth.local.login_mode()?;
    state.set_local_login(local_login);
    match local_login {
        kimmy_api::LocalLogin::Always => {}
        kimmy_api::LocalLogin::LoopbackOnly => info!(
            "local login answers loopback connections only; a token already issued keeps \
             working, and a reverse proxy on this host will look like loopback"
        ),
        kimmy_api::LocalLogin::Disabled => warn!(
            "local login is DISABLED; only the identity provider can authenticate a caller, \
             and a token already issued keeps working until it expires"
        ),
    }

    // How much memory resident HNSW graphs may take between them. Set on the
    // built state rather than passed into the constructor every test shares:
    // like the audit mode above it is a property of the deployment.
    state.vectors.set_max_bytes(caches.graphs.bytes);
    // How many graphs build at once, off the request path (ADR-245).
    state.vectors.set_build_concurrency(config.vector.index_cache.build_concurrency);
    if let Some(min) = vector_min_index {
        state.vectors.set_min_vectors(min);
    }
    // What one aggregation may hold, and the pool they draw on together (ADR-269).
    // Unset, they are worked out from the memory the process runs under, and the line says
    // from what.
    let (aggregate_memory, resolved, expressions) = config.aggregate.memory();
    info!(
        pool_bytes = resolved.pool,
        limit_bytes = resolved.limit,
        pool_source = %resolved.pool_source,
        limit_source = %resolved.limit_source,
        "{}",
        resolved.describe()
    );
    // What the values in hand of expressions may take, an account of its own (ADR-314).
    info!(bytes = expressions.bytes, source = %expressions.source, "{}", expressions.describe());
    state.set_aggregate_memory(aggregate_memory);
    // What one write may take for the merge state of its document (ADR-318), and why.
    let memory = crate::aggmem::detect_system();
    let page_cache = config.caches(&memory).pages.bytes;
    let limit_bytes = crate::aggmem::merge_state_share(&memory, page_cache);
    info!(
        limit_bytes,
        source = %memory.origin,
        "merge state memory: one write may take {limit_bytes} bytes (a quarter of what the store leaves \
         of {}, {} bytes)",
        memory.origin,
        memory.bytes
    );
    state.engine.set_merge_state_memory(limit_bytes);
    kimmy_storage::before_a_large_write(move || {
        crate::allocator::give_back_if_half_full(memory.bytes);
    });
    // What the bodies of requests may take together once they are parsed (ADR-319): the same share,
    // an account of its own.
    info!(
        limit_bytes,
        source = %memory.origin,
        "request body memory: all requests together may take {limit_bytes} bytes for their bodies \
         (a quarter of what the store leaves of {}, {} bytes)",
        memory.origin,
        memory.bytes
    );
    state.set_request_memory(limit_bytes);
    // What filters may take for as long as a change stream is open or a webhook registered: half of
    // that share and a quarter of it.
    state.set_filter_memory(limit_bytes);
    let filters = state.filter_memory();
    info!(
        streams_bytes = filters.of_streams(),
        webhooks_bytes = filters.of_webhooks(),
        source = %memory.origin,
        "filter memory: the filters of all open change streams together may take {} bytes, and those \
         of all webhooks {} (of what the store leaves of {}, {} bytes)",
        filters.of_streams(),
        filters.of_webhooks(),
        memory.origin,
        memory.bytes
    );
    // What the pages of documents may take together (ADR-322): one and a half times that share. The
    // largest write takes two and a half, and leaves the pages an eighth, so that those of some
    // megabytes do not keep it out.
    let page_bytes = limit_bytes + limit_bytes / 2;
    info!(
        limit_bytes = page_bytes,
        source = %memory.origin,
        "page memory: the pages of all finds together may take {page_bytes} bytes, and one of them \
         all of it (three eighths of what the store leaves of {}, {} bytes)",
        memory.origin,
        memory.bytes
    );
    state.set_page_memory(page_bytes, limit_bytes + limit_bytes / 8);
    state.set_max_semantic_subscriptions(config.vector.max_semantic_subscriptions);

    // The OTLP counters, reading the same atomics `/metrics` renders. Here
    // rather than in `logging::init` because the counters live in this state
    // and this state needs a database, which does not exist when the
    // subscriber is installed. With no collector configured the global meter
    // is a no-op and this registers nothing (ADR-070).
    crate::logging::TelemetryGuard::bridge_metrics(&state);

    // MCP shares the state rather than being handed its own, so an agent tool
    // and the REST route beside it reach the same engine through the same
    // authorization check. See kimmy-mcp's crate documentation.
    //
    // Merged through `router_with` rather than onto the finished router: a
    // router merged afterwards sits outside the layer that counts, times,
    // traces and challenges, which is how `/mcp` came to answer 401 with no
    // `WWW-Authenticate` and to be missing from `/metrics` entirely.
    let mcp = config.server.mcp.then(|| {
        kimmy_mcp::mcp_router(
            Arc::clone(&state),
            config.server.mcp_allowed_hosts.clone(),
            config.server.request_limits(),
        )
    });
    let serving_mcp = mcp.is_some();
    // The request deadline and body ceiling ride in with the router rather
    // than the state: they are parameters of the middleware stack, fixed when
    // the table is built (ADR-099).
    let app =
        kimmy_api::router_with_limits(Arc::clone(&state), mcp, config.server.request_limits());
    if serving_mcp {
        info!("serving MCP at /mcp");
    }

    // A halted host starts and stays up (ADR-274). Every write the ordinary start makes between
    // here and `spawn_cluster` (the registry's record, the reconciles, the collector, the drop
    // purger, the cluster and the rest) is a write the halted store refuses, and two of them turn a
    // refusal into an exit, so none of them runs: the router goes in with the state as it is, which
    // answers `/healthz`, `/readyz` (not ready, with the reason) and `/metrics` and refuses the
    // rest, and a stop ends it as it ends any run.
    if let Some(halt) = engine.halted() {
        warn!(
            reason = %halt.reason(),
            "this host starts halted: it serves its probes and its scrape and nothing else, starts \
             no listener of the cluster, no dial and no background task, and records no start (a \
             halted host is the end of its service, not a run to measure)"
        );
        lifecycle::settle(&config.storage.data_dir);
        front.install(app);
        let served = serving.await;
        stop.begin();
        let closed = close_for_exit(&engine, WRITES_CLOSE_CAP);
        let (served, connections) = match served {
            Ok(connections) => (Ok(()), Some(connections)),
            Err(e) => (Err(e), None),
        };
        if let Some(connections) = connections
            && tokio::time::timeout(WRITES_CLOSE_CAP, connections).await.is_err()
        {
            warn!("HTTP connections were still open at the end of the stop's window");
        }
        return Ok(Served {
            engine: Some(engine),
            outcome: served.context("serving"),
            closed,
            stop_by: Arc::clone(&stop.by),
            test_stop,
        });
    }

    // A rewound store leaves the other members a document that names its rewind, before a peer can ask it anything: a
    // member that joins later tells the webhooks' receivers of the rewind from it, also where this node stops before the
    // dispatcher's first pass. Not fatal: each pass writes it too, where it is missing, and sends nothing while it cannot.
    if let Err(e) = kimmy_api::dispatch::write_the_rewind(&state) {
        warn!(
            error = %e,
            "could not leave the other members the document of this database's rewind; the webhook dispatcher tries \
             again at each pass, and sends nothing until it can"
        );
    }

    // Published so `/v1/topology` can tell a client where this node is. The
    // record replicates like any other document, which is what lets one node
    // answer for the whole cluster; liveness comes from SWIM separately.
    if let Some(endpoint) = kimmy_api::topology::advertised_endpoint(
        config.server.advertise.as_deref(),
        local,
        config.server.tls.is_enabled(),
    ) && let Err(e) = kimmy_api::topology::register(&state, &endpoint)
    {
        // Not fatal: a node that cannot publish its address still serves. The
        // cost is that clients are not told about it, which is worth a loud
        // line rather than a refusal to start.
        warn!(error = %e.message, "could not register this node in the client topology");
    }

    // Federation, if an external provider is configured. The verifier is
    // installed *before* anything is served, with no keys in it yet; the keys
    // arrive from the provider behind the node.
    //
    // Deliberately not awaited. A briefly unreachable identity provider must
    // not stop a database from restarting — during an incident that is exactly
    // when both are being restarted — so the fetch retries in the background
    // and local users keep working the whole time. `kimmyd check-config` is
    // where an operator gets the live answer.
    let jwks_handle = match config.auth.oidc.settings() {
        None => None,
        Some(settings) => {
            let verifier = OidcVerifier::new(settings).context("configuring the OIDC verifier")?;
            info!(
                issuer = verifier.issuer(),
                audience = verifier.settings().audience,
                roles_claim = verifier.settings().roles_claim,
                mappings = verifier.settings().role_mappings.len(),
                "federating with an external identity provider"
            );
            // Whether this node can name itself to an authorization server, said
            // once at startup rather than left to be inferred from a 404. An
            // operator who set an opaque audience and expected RFC 9728 to
            // appear has no other way to find out why it did not, and the two
            // configurations are otherwise indistinguishable from the outside.
            match verifier.settings().resource_identifier() {
                Some(resource) => info!(
                    resource,
                    path = kimmy_auth::PROTECTED_RESOURCE_METADATA_PATH,
                    "publishing protected resource metadata"
                ),
                None => info!(
                    audience = verifier.settings().audience,
                    "the audience is not an https URI, so no protected resource metadata is \
                     published and clients cannot ask this node's provider for a token scoped \
                     to it; set auth.oidc.audience to the public URL clients reach this node at \
                     to enable it"
                ),
            }
            let federation = kimmy_api::Federation::new(verifier);
            state.set_federation(Arc::clone(&federation));
            // Built here, not inside the task, and for the same reason as the
            // webhook client and the cluster's TLS: it is a builder failure, not
            // a network one, so it cannot be retried and will not come right.
            // Inside the task it used to warn once and return, leaving every
            // federated token refused for the life of the process while the node
            // went on serving -- and under supervision that return is a death,
            // so the same misconfiguration became a restart loop instead. Built
            // before anything is spawned, it fails the start, which is what a
            // node that cannot do a duty it was configured for should do.
            //
            // Only when OIDC is configured: this arm is that condition.
            let http = jwks_client().context("building the HTTP client for OIDC key refresh")?;
            Some(spawn_jwks_refresher(
                federation,
                Duration::from_secs(config.auth.oidc.refresh_interval_secs),
                Arc::clone(&state),
                shutdown.clone(),
                http,
            ))
        }
    };

    // What a database's drop covers and this member still holds is buried before
    // it serves, the cluster is spawned or the purger starts (ADR-229): a drop
    // a member on the previous build applied as a plain collection drop, one
    // that stopped between its tombstone and its burials, a restore. The
    // purger's first turn finds the burials owed. A stop ends it at a safe
    // point, between two burials, and the next start does what is left.
    match kimmy_storage::blocking(|| engine.reconcile_database_tombstones()) {
        Ok(_) => {}
        Err(kimmy_storage::StorageError::Stopping(_)) => {
            info!("a stop was asked for while databases were reconciled; stopping without serving");
            return Ok(ended_before_serving(serving, Some(engine), Arc::clone(&stop.by)).await);
        }
        Err(e) => {
            return Err(anyhow::Error::new(e).context("burying what a database's drop covers"));
        }
    }

    // What a newer life of a collection took in of the life before a drop that
    // reached it late is removed before it serves (ADR-231): a store left with
    // such stragglers, or a sweep a stop cut short. The floor each sweep sets
    // says it was done, so a store with nothing owed passes through.
    match kimmy_storage::blocking(|| engine.reconcile_late_drops()) {
        Ok(_) => {}
        Err(kimmy_storage::StorageError::Stopping(_)) => {
            info!("a stop was asked for while late drops were swept; stopping without serving");
            return Ok(ended_before_serving(serving, Some(engine), Arc::clone(&stop.by)).await);
        }
        Err(e) => {
            return Err(anyhow::Error::new(e).context("sweeping what a late drop left behind"));
        }
    }

    let gc_handle =
        spawn_collector(Arc::clone(&engine), &config, shutdown.clone(), Arc::clone(&catch_up));
    state.metrics.set_purge_counters(engine.purge_counters());
    let purger_handle = spawn_drop_purger(Arc::clone(&engine), shutdown.clone());
    let abandoner_handle =
        spawn_stage_abandoner(Arc::clone(&engine), shutdown.clone(), Arc::clone(&catch_up));
    let cluster = spawn_cluster(
        Arc::clone(&engine),
        Arc::clone(&state),
        &config,
        shutdown.clone(),
        boot.as_bytes().to_vec(),
        facts_hook,
    )
    .await?;

    // The routes see the live member set only once the cluster is up, which is
    // after the router was built — hence a late hand-off rather than a
    // constructor argument.
    if let Some(members) = cluster.members.clone() {
        state.set_members(members);
    }

    // The webhook dispatcher is an ordinary oplog consumer, like the embedding
    // worker below. It derives which subscriptions it owns from the same live
    // member set SWIM maintains, so a node dying hands its subscriptions to a
    // survivor without anything being elected. See ADR-045.
    let webhook_handle = {
        let state = Arc::clone(&state);
        let egress = kimmy_api::egress::EgressPolicy::new(
            kimmy_api::egress::WEBHOOKS,
            config.webhooks.allowed_hosts.clone(),
        );
        let members = cluster.members.clone();
        let limits = kimmy_api::dispatch::Limits {
            max_concurrent_deliveries: config.webhooks.max_concurrent_deliveries,
            max_payload_bytes: config.webhooks.max_payload_bytes,
            oplog_retention: Duration::from_secs(config.storage.oplog_retention_secs),
            clock_difference: Duration::from_secs(config.storage.max_clock_skew_secs),
            // A cadence rather than a policy, so it stays out of the config
            // file — see `Limits::DEFAULT_PROGRESS_HEARTBEAT`. The pass and the
            // retry terms are the dispatcher's own.
            ..Default::default()
        };
        // The webhook margin check: a margin at or above the oplog retention lets a quiet
        // subscription's token be collected before it is moved. The node starts; it says so here, once, and in its
        // own topology entry.
        if let Some(warning) = limits.margin_warning() {
            warn!(
                progress_heartbeat_secs = limits.progress_heartbeat.as_secs(),
                dispatcher_pass_secs = limits.dispatcher_pass.as_secs(),
                one_retry_secs = limits.one_retry.as_secs(),
                clock_difference_secs = limits.clock_difference.as_secs(),
                margin_secs = limits.margin().as_secs(),
                oplog_retention_secs = limits.oplog_retention.as_secs(),
                "the webhook margin is at least storage.oplog_retention_secs: a quiet webhook subscription's token can \
                 be collected before it is moved, and its receiver told to read again; raise the oplog retention above \
                 the margin"
            );
            state.set_webhook_margin_warning(warning);
        }
        // This node's own id, which exists whether or not clustering does —
        // so ownership needs no placeholder address for the single-node case.
        // With no member set, the union is just `me` and one node owns
        // everything (ADR-051).
        let me = engine.node_id();
        // Built here, not inside the task: a client that will not build is a
        // startup failure, because there is no configuration that turns webhook
        // delivery off and a subscription can be created at runtime (ADR-184).
        let client =
            kimmy_api::dispatch::client(&egress).context("building the webhook delivery client")?;
        let class_shutdown = shutdown.clone();
        let cell = cells.webhooks();
        kimmy_task::supervise("webhook_dispatcher", shutdown.clone(), async move {
            // The class's heartbeat is visible to this task and to no other
            // (ADR-213): a task-local, so another task's commit on the same worker
            // can never beat this class.
            kimmy_storage::class_step::scope(
                cell,
                kimmy_api::dispatch::run(
                    state,
                    egress,
                    me,
                    members,
                    limits,
                    client,
                    class_shutdown,
                ),
            )
            .await;
        })
    };

    // The runtime-stall probe behind `kimmy_runtime_stall_seconds`: a timer
    // that should fire every 250 ms and records how late it was. It runs on
    // the same workers as everything else, so a worker blocked on the storage
    // lock or an fsync shows up here as a number before it shows up as a
    // peer's 5 s handshake timeout or a member marked down.
    let stall_probe = {
        let state = Arc::clone(&state);
        kimmy_task::supervise("stall_probe", shutdown.clone(), async move {
            let period = std::time::Duration::from_millis(250);
            loop {
                let t = std::time::Instant::now();
                // This wakes on a member that has nothing else to do, and that is when nobody gives back what a large
                // request freed. The time it takes is part of what is measured, as it keeps a worker busy.
                crate::allocator::give_back_what_was_freed_before();
                tokio::time::sleep(period).await;
                state.metrics.record_runtime_stall(t.elapsed().saturating_sub(period));
            }
        })
    };

    // TTL expiry, or with it switched off the check that says which
    // collections nobody can expire.
    state.set_expiry_off(config.storage.ttl_interval_secs == 0);
    let expiry_handle = Some(spawn_expiry(
        Arc::clone(&state),
        cluster.members.clone(),
        config.storage.ttl_interval_secs,
        shutdown.clone(),
        cells.ttl(),
    ));

    // Keeps each node's view of "is this token still good" honest. Another
    // ordinary oplog consumer, which is also what makes revoking on one node
    // take effect on every node: a replicated write to `__users` publishes on
    // the node that applied it (ADR-052).
    let sessions_handle = kimmy_task::supervise(
        "session_invalidator",
        shutdown.clone(),
        kimmy_api::sessions::invalidator(&engine, state.sessions.clone()),
    );

    // The same shape, one cache over. Dropping a collection forgets its vector
    // index on the member that took the request; a drop that arrives by
    // replication is applied by the sync path, which runs no route, so without
    // this consumer that member keeps the graph resident and its snapshot on
    // disk for a collection that no longer exists.
    let vector_index_handle = kimmy_task::supervise(
        "vector_index_invalidator",
        shutdown.clone(),
        kimmy_api::vectors::invalidator(&state),
    );

    // Snapshots left by a drop this node was not running for are reached by
    // neither the routes nor the consumer: nothing opens a snapshot directory
    // until something asks for that collection, and nothing asks for one that
    // no longer exists. Swept once, here, before any graph can be building.
    // That ordering is what makes removing the `<id>.build` staging
    // directories safe: the listener has not bound and the consumer above only
    // forgets, so no build is writing one, and anything staged was left by a
    // build the previous process did not finish. The listener is the only
    // thing this orders against: the embedding worker below never reads or
    // writes a snapshot, and the sweep is disk hygiene, not a correctness
    // step — the load boundary's `created` check is what refuses a previous
    // incarnation's graph, swept or not. Kept on the critical path on purpose:
    // a readdir and a `meta.json` parse per live vector collection, against a
    // restart that already takes seconds, buys the one arrangement with no
    // race.
    match kimmy_storage::blocking(|| {
        engine
            .live_collections()
            .map(|live| state.vectors.sweep_snapshots(&live, kimmy_vector::Staging::Remove))
    }) {
        Ok(removed) if removed > 0 => {
            info!(
                removed,
                "removed HNSW snapshots this node holds no collection for, or that a previous \
                 collection of the same name left behind, and staging directories of interrupted \
                 builds"
            );
        }
        Ok(_) => {}
        Err(e) => warn!(error = %e, "could not sweep stale HNSW snapshots"),
    }

    // The embedding worker is an ordinary change-stream subscriber, so it runs
    // alongside the server rather than inside the write path. A write returns
    // as soon as its oplog entry is durable; embedding catches up behind it.
    //
    // Disabled by `[vector] worker_enabled = false` or
    // --disable-vector-worker: this node then consumes embeddings by
    // replication instead of producing provider calls, which is how a
    // deployment pins embedding work to designated members.
    let worker_handle = if config.vector.worker_enabled {
        // Ownership over the same rendezvous function as webhooks and expiry:
        // per collection, derived from the live member set, no agreement
        // needed. Backfill scans and deferred re-checks run only on the owner,
        // which is what keeps a replicated `ConfigureVectors` entry from being
        // a full-corpus provider bill on every member at once.
        let worker_me = engine.node_id();
        let worker_members = cluster.members.clone();
        let worker_gate = state.catch_up().cloned();
        let worker_clustered = config.cluster.enabled;
        let worker_counters = Arc::new(kimmy_vector::WorkerCounters::default());
        state.metrics.set_vector_counters(Arc::clone(&worker_counters));
        let batching = config.vector.batch.settings();
        let worker_cell = cells.embeddings();
        let worker_stop = shutdown.clone();
        Some(kimmy_task::supervise("embedding_worker", shutdown.clone(), {
            let engine = Arc::clone(&engine);
            let retrying = shutdown.clone();
            // The whole task runs under the embedding class's cell, which is what
            // lets the worker's beats, phases and faults reach it (ADR-213).
            kimmy_storage::class_step::scope(worker_cell, async move {
                let mut worker = kimmy_vector::EmbeddingWorker::new(engine);
                worker.set_shutdown(worker_stop);
                worker.set_batching(batching);
                worker.set_policy(providers);
                if let Some(check) =
                    embedding_owner_check(worker_me, worker_members, worker_gate, worker_clustered)
                {
                    worker.set_owner_check(check);
                }
                worker.set_counters(worker_counters);
                // Every error `run` returns is a storage error, which is
                // transient: it used to return here, and node.rs logged
                // "embedding worker stopped" while embedding stayed stopped
                // until the next restart (ADR-184). Retried in place instead,
                // and `kimmy_task_retries_total{task="embedding_worker"}`
                // counts the attempts so a permanent failure is visible as a
                // rising count rather than as silence.
                let mut retry = kimmy_task::Retry::new(
                    "embedding_worker",
                    EMBEDDING_RETRY_FIRST,
                    EMBEDDING_RETRY_MAX,
                );
                // The loop lives in `Retry::forever` rather than here. Written
                // out at this call site first, and the whole workspace suite
                // passed with its `Err` arm returning instead of retrying —
                // so the one rule this is about had no test anywhere. Returning
                // from `forever` is a death, which is what should happen if
                // this worker ever finishes.
                retry.forever(&retrying, &mut worker, |w| Box::pin(w.run())).await;
            })
        }))
    } else {
        warn!(
            "embedding worker is disabled; collections with server-side providers will not embed \
             on this node — vectors arrive by replication from workers elsewhere"
        );
        None
    };

    // The LLM summary compaction worker (ADR-290): observed oplog consumer keeping
    // `{coll}.__summaries` up to date without ever blocking writes. Disabled by
    // `[summary] worker_enabled = false` or `--disable-summary-worker`.
    let summary_worker_handle = if config.summary.worker_enabled {
        let worker_me = engine.node_id();
        let worker_members = cluster.members.clone();
        let worker_gate = state.catch_up().cloned();
        let worker_clustered = config.cluster.enabled;
        let expected_members = config.cluster.expected_members;
        let summary_metrics = Arc::new(kimmy_summary::SummaryMetrics::new());
        state.metrics.set_summary_metrics(Arc::clone(&summary_metrics));
        let worker_cfg = kimmy_summary::SummaryWorkerConfig {
            max_concurrent_calls: config.summary.max_concurrent_calls,
            require_majority: summary_require_majority,
            ..kimmy_summary::SummaryWorkerConfig::default()
        };
        let worker_cell = cells.summaries();
        let worker_stop = shutdown.clone();
        Some(kimmy_task::supervise("summary_worker", shutdown.clone(), {
            let engine = Arc::clone(&engine);
            let retrying = shutdown.clone();
            kimmy_storage::class_step::scope(worker_cell, async move {
                let mut worker =
                    kimmy_summary::SummaryWorker::with_config(engine, worker_cfg, worker_stop);
                worker.set_policy(summary_policy);
                worker.set_metrics(summary_metrics);
                if let Some(check) = summary_owner_check(
                    worker_me,
                    worker_members.clone(),
                    worker_gate,
                    worker_clustered,
                ) {
                    worker.set_owner_check(check);
                }
                if let Some(members) = worker_members {
                    worker.set_members(members, expected_members);
                }
                let mut retry = kimmy_task::Retry::new(
                    "summary_worker",
                    SUMMARY_RETRY_FIRST,
                    SUMMARY_RETRY_MAX,
                );
                retry.forever(&retrying, &mut worker, |w| Box::pin(w.run())).await;
            })
        }))
    } else {
        warn!(
            "summary worker is disabled; collections with summaries configured will not run LLM \
             compaction on this node — summaries arrive by replication from workers elsewhere"
        );
        None
    };

    // Only with TLS configured: with it off there is no file to watch, so
    // there is no task to run (ADR-049).
    let cert_reloader = match (&tls, config.server.tls.pair()) {
        (Some(tls), Some((cert, key))) => Some(spawn_cert_reloader(
            tls.clone(),
            cert.to_path_buf(),
            key.to_path_buf(),
            Arc::clone(&state),
            shutdown.clone(),
        )),
        _ => None,
    };

    // The yield evaluator: a named OS thread, **supervised** (a panic in it ends the
    // process as a task's does) and never a runtime task, because its whole point is
    // that a stalled runtime cannot stop it (ADR-213). It reads atomics and one view
    // load, holds no engine, and is frozen at the stop's first signal and not joined.
    {
        let handle = kimmy_cluster::yielding::driver::EvaluatorHandle::new(
            Arc::clone(&eval_clock) as Arc<dyn kimmy_cluster::yielding::driver::Clock>,
            Arc::clone(&published),
        );
        let inputs = crate::yielding::YieldInputs {
            cells: cells.0,
            marks: state.metrics.probe_marks(),
            members: cluster.members.clone(),
            catch_up: state.catch_up().cloned(),
            ttl_disabled: config.storage.ttl_interval_secs == 0,
            embeddings_disabled: !config.vector.worker_enabled,
            summaries_disabled: !config.summary.worker_enabled
                || !crate::yielding::SUMMARIES_INSTRUMENTED,
            stopping: Arc::clone(&stop.stopping),
            ttl_holders: Arc::clone(&ttl_holders),
            writer_hold: engine.writer_hold_word(),
        };
        let body = handle.clone();
        stop.attach_evaluator(handle);
        let thread = kimmy_task::supervise_thread("yield_evaluator", shutdown.clone(), move || {
            kimmy_cluster::yielding::driver::run(prepared, inputs, &body);
        })
        .context("starting the yield evaluator thread")?;
        // Not joined at the stop (it is frozen and ends at once, holding nothing).
        drop(thread);
    }

    // Every background writer has been spawned, so which of them this node
    // runs is known, and it is fixed before anything can scrape: a
    // progress-age row that appeared after the first scrape would be a series
    // a dashboard could lose (ADR-187).
    state.metrics.fix_progress_writers(&kimmy_task::started());

    // Serving from here on: what this start inherited has been announced, and
    // an exit of this run no longer carries it (ADR-190's lifecycle half).
    lifecycle::settle(&config.storage.data_dir);
    // This start reached serving: a record for the next, which reads it to measure
    // this run's length and to see what this start itself followed (ADR-213).
    lifecycle::record_start(
        &config.storage.data_dir,
        &boot.simple().to_string(),
        probation_inputs.end.label(),
    );

    if stop.by.get().is_some() {
        // A stop asked for while the node started: it stops as soon as serving
        // is entered, and does not say it serves.
        info!("a stop was asked for while the node was starting; stopping");
    } else if tls.is_some() {
        info!(
            bind = %local,
            poll_secs = CERT_POLL_INTERVAL.as_secs(),
            "serving HTTPS, WebSocket over TLS, and MCP; SIGHUP or a changed file reloads the certificate"
        );
    } else {
        info!(bind = %local, "serving HTTP and WebSocket");
        if !is_loopback(&local) && !config.auth.insecure_no_auth {
            // Not fatal — terminating TLS at a proxy or a service mesh is a
            // legitimate deployment, and refusing to start would break every
            // one of them. But it is worth saying out loud, because the failure
            // it warns about is silent: nothing about a working request reveals
            // that the token authorising it crossed the wire in the clear.
            warn!(
                bind = %local,
                "serving plaintext HTTP on a non-loopback address; tokens and passwords cross \
                 the wire unencrypted. Set server.tls.cert_file and server.tls.key_file, or \
                 terminate TLS at a proxy in front of this node"
            );
        }
    }

    // Armed here, just before the router is installed, and the kill waits a
    // further `TEST_KILL_GRACE` after that: it lands after the node serves, so it
    // can never turn a start into a crash loop, and can never be mistaken for a
    // startup failure.
    kimmy_task::arm_test_kills();
    // The yield test switches wait for the node to serve as well (ADR-213): the
    // fail steps count their delay from here, and the runtime stall begins.
    test_switches.arm(shutdown.clone(), &engine);
    if let [rows, ms] = &serve_walk
        && (rows.is_some() || ms.is_some())
    {
        kimmy_storage::set_test_serve_walk_budget(rows.flatten(), ms.flatten());
    }
    if let Some(linear) = serve_walk_path {
        kimmy_storage::set_test_serve_walk_linear(linear);
    }
    if let Some(Some(delay)) = walk_row_delay {
        kimmy_storage::walk::set_test_walk_row_delay(delay);
    }
    if let Some(Some(delay)) = page_read_delay {
        engine.set_test_page_read_delay(delay);
    }
    match test_stop {
        // A test's stand-in for a walk serving a peer, which holds the engine
        // on a blocking thread for as long as it runs. The run goes on only
        // once that thread is running with the engine: a task not yet polled
        // would be dropped by the runtime's shutdown, and its reference with
        // it, and `panic_in_run` would then test a store that closed.
        Some(TestStop::HoldEngine | TestStop::PanicInRun) => {
            let engine = Arc::clone(&engine);
            let (holding, held) = tokio::sync::oneshot::channel();
            // UNSUPERVISED: a test switch whose task is meant never to end.
            tokio::spawn(async move {
                kimmy_storage::blocking(move || {
                    let _held = engine;
                    let _ = holding.send(());
                    std::thread::sleep(Duration::from_secs(24 * 60 * 60));
                });
            });
            let _ = held.await;
        }
        Some(TestStop::PanicInWrite) => {
            let engine = Arc::clone(&engine);
            // UNSUPERVISED: a test switch whose panic is the point of it.
            tokio::spawn(async move { kimmy_storage::blocking(|| engine.panic_inside_a_write()) });
        }
        // The start fails here, after the store is open and its tasks are
        // running, with a thread that holds the engine and panics after the
        // runtime has begun to shut down (the last owner of the engine dropping
        // it while unwinding, where redb skips its close), and a supervised task
        // inside a storage step that ends after the failure and then polls a
        // timer (a task running on into a runtime that is going away panics).
        Some(TestStop::FailStart(hold)) => {
            let engine = Arc::clone(&engine);
            // Both are running before the start fails, said by each from inside
            // its storage step: a task spawned and not yet polled when the
            // failure is announced is aborted without having run, and a start
            // that failed with neither running closed the store with nothing
            // left to wait for, on a runner slow to start its tasks.
            let (holding, held) = tokio::sync::oneshot::channel();
            // UNSUPERVISED: a test switch whose panic is the point of it.
            tokio::spawn(async move {
                kimmy_storage::blocking(move || {
                    let _held = engine;
                    let _ = holding.send(());
                    std::thread::sleep(hold);
                    panic!("a task panicked holding the engine (KIMMY_TEST_STOP=fail_start)");
                })
            });
            let (inside, in_a_step) = tokio::sync::oneshot::channel();
            // Under the retention collector's name, which is the task this
            // stands in for (a name outside `kimmy_task::TASKS` is refused by the
            // guard that keeps its metric labels honest).
            kimmy_task::supervise("retention_collector", shutdown.clone(), async move {
                kimmy_storage::blocking(move || {
                    let _ = inside.send(());
                    std::thread::sleep(Duration::from_millis(300));
                });
                tokio::time::sleep(Duration::from_secs(60)).await;
            });
            let _ = held.await;
            let _ = in_a_step.await;
            return Err(anyhow::anyhow!(
                "the start failed on purpose (KIMMY_TEST_STOP=fail_start)"
            ));
        }
        Some(TestStop::SlowApply(delay)) => engine.slow_peer_applies(delay),
        _ => {}
    }
    if let Some(call) = fail_storage {
        arm_storage_switch_when_serving(&front, &engine, call);
    }
    // A running host that halts stops its background work (ADR-274): the supervised tasks
    // (retention, the drop purger, expiry, the embedding worker, the webhook dispatcher,
    // replication, the cluster listener, SWIM) are told to stop as they are at a shutdown, so a
    // halted host does not log a refused write on every tick, while the HTTP front stays up for its
    // probes and its scrape until the process is signalled. The halt itself is logged once, by the
    // engine.
    {
        let (engine, shutdown) = (Arc::clone(&engine), shutdown.clone());
        // UNSUPERVISED: a watcher that ends at the halt, or with the process.
        tokio::spawn(async move {
            loop {
                if engine.halted().is_some() {
                    warn!("this host is halted: its background work stops");
                    shutdown.begin();
                    return;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        });
    }
    // An accept error that is the HTTP listener's own, counted beside the
    // cluster listener's on `kimmy_accept_errors_total{listener}`.
    let on_accept_error = accept_error_hook(Arc::clone(&state), |state| &state.metrics);
    let _ = accept_slot.set(on_accept_error.clone());
    // The swap: from here the listener that has been answering as an opening
    // node hands every request to the node's router (ADR-198).
    front.install(app);
    let served = match test_stop {
        Some(TestStop::PanicInRun) => {
            panic!("node::run panicked on purpose (KIMMY_TEST_STOP=panic_in_run)")
        }
        Some(TestStop::ServeError) => {
            drop(serving);
            Err(anyhow::anyhow!("serving failed on purpose (KIMMY_TEST_STOP=serve_error)"))
        }
        _ => serving.await,
    };
    let writes_by = tokio::time::Instant::now() + WRITES_CLOSE_CAP;
    let (served, connections) = match served {
        Ok(connections) => (Ok(()), Some(connections)),
        Err(e) => (Err(e), None),
    };
    // Before the close and every wait below: from here on a supervised task
    // ending is a stop, not a death. `serve` has already announced it on the
    // signal path; this covers the path where serving itself failed, where no
    // signal ever arrived, so a task the close then refuses meets a stop that
    // has begun rather than a failure to retry.
    stop.begin();
    // Closed to writes the moment serving ends, whether at the signal or on
    // an error, before anything below waits: from here no transaction can
    // begin (ADR-192), so a loop that commits again and again, an expiry
    // pass's deletes or a round's applies, ends at its next commit rather
    // than running on through the wait. A write in progress is waited for,
    // up to the cap. Kept apart from the outcome, so a serving error cannot
    // hide it.
    let closed = close_for_exit(&engine, WRITES_CLOSE_CAP);
    let served = served.context("serving");

    // **Every task that can be inside a storage step is waited for before
    // the runtime is shut down**, within the window the close to writes has
    // always had (`writes_by`): a task inside `kimmy_storage::blocking` runs
    // on after the step returns until its next yield, whatever aborted it,
    // and a timer it polls on the way once the runtime has begun to shut
    // down panics (0.40.1: "A Tokio 1.x context was found, but it is being
    // shutdown"). Most of these are the writes the close would wait for
    // anyway. At the window's end what is left is aborted, as before.
    //
    // The HTTP connections first: a request still in flight at the drain
    // deadline was told to stop there, and its connection's task ends once it
    // has. It may have queued a schema change's confirmation, so the pushers
    // after it.
    if let Some(connections) = connections
        && tokio::time::timeout_at(writes_by, connections).await.is_err()
    {
        warn!(
            "HTTP connections were still open at the end of the stop's window; left to the runtime"
        );
    }
    // The confirmation drivers: a push they abandon is a window the member
    // applies or not, and anti-entropy carries it either way; left running,
    // one holds the engine and a connection for up to a push's timeout after
    // the drain (ADR-191).
    if let Some(confirmer) = &cluster.confirmer
        && tokio::time::timeout_at(writes_by, confirmer.stop_all()).await.is_err()
    {
        confirmer.abort_all();
        warn!("schema-change push drivers were still running at the end of the stop's window");
    }
    // The supervised tasks each stopped their work at the signal, and each
    // supervisor ends once its work has (`kimmy_task`). Nothing below holds
    // state an abort would lose: the certificate reloader and the key
    // refresher hold what is already installed; the session and vector-index
    // invalidators hold caches the next start rebuilds; the embedding
    // worker's position is durable, so what it had not finished is
    // re-delivered; a retention pass, a purge chunk and an expiry delete are
    // each a transaction that committed or did not; anti-entropy is
    // idempotent and resumes from version vectors; and the webhook dispatcher
    // records progress only after an endpoint accepts.
    let supervised = [
        cert_reloader,
        jwks_handle,
        Some(sessions_handle),
        Some(vector_index_handle),
        Some(stall_probe),
        worker_handle,
        summary_worker_handle,
        gc_handle,
        Some(purger_handle),
        Some(abandoner_handle),
        expiry_handle,
        Some(webhook_handle),
    ]
    .into_iter()
    .flatten()
    .chain(cluster.tasks);
    for mut handle in supervised {
        if tokio::time::timeout_at(writes_by, &mut handle).await.is_err() {
            handle.abort();
            warn!("a background task was still stopping at the end of the stop's window; aborted");
        }
    }

    // `run` closes the engine to writes, and `conclude` closes it and then
    // writes the exit marker, in that order.
    Ok(Served {
        engine: Some(engine),
        outcome: served,
        closed,
        stop_by: Arc::clone(&stop.by),
        test_stop,
    })
}

/// Close the engine to writes, waiting up to `cap` for one in progress; an
/// error when it did not end in time, which `run` records as no clean exit.
fn close_for_exit(engine: &Engine, cap: Duration) -> Result<()> {
    if kimmy_storage::blocking(|| engine.close_writes(cap)) {
        Ok(())
    } else {
        Err(WritesStillOpen.into())
    }
}

/// How long a shutdown waits, after the drain, for a write transaction still
/// in progress to end before it gives up on a clean exit (ADR-192).
const WRITES_CLOSE_CAP: Duration = Duration::from_secs(10);

/// A write transaction was still in progress `WRITES_CLOSE_CAP` after the
/// drain ended. The engine is not closed, and the run records
/// `storage_not_closed`: the next start repairs the store.
#[derive(Debug)]
pub struct WritesStillOpen;

impl std::fmt::Display for WritesStillOpen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a write was still in progress {} s after the shutdown drain ended; exiting without \
             closing the storage engine",
            WRITES_CLOSE_CAP.as_secs()
        )
    }
}

impl std::error::Error for WritesStillOpen {}

/// Record how this run ended (ADR-147), once `closed` says whether the
/// engine was closed cleanly, and return what `main` exits on.
///
/// `exit = "shutdown"` needs both a stop at the signal and a clean close. A
/// close that did not happen, whatever the run ended on, is recorded as
/// `storage_not_closed` with its cause: the next start repairs the store, and
/// says why.
fn record_outcome(
    data_dir: &std::path::Path,
    outcome: Result<()>,
    closed: std::result::Result<(), String>,
    locked: bool,
) -> Result<()> {
    match (outcome, closed) {
        (outcome, Err(cause)) => {
            if let Err(e) = &outcome
                && e.downcast_ref::<WritesStillOpen>().is_none()
            {
                info!(error = format!("{e:#}"), "exiting on an error");
            }
            lifecycle::record_storage_not_closed(data_dir, &cause);
            error!(
                error = %cause,
                "exiting without closing the storage engine; the next start repairs the database"
            );
            // The run's own error stays underneath, so what `main` prints
            // still names why the start or the run failed (a port in use, a
            // refused issuer), not only that the store was left open.
            match outcome {
                Err(e) if e.downcast_ref::<WritesStillOpen>().is_none() => {
                    Err(e.context(StorageNotClosed(cause)))
                }
                _ => Err(StorageNotClosed(cause).into()),
            }
        }
        (Ok(()), Ok(())) => {
            lifecycle::record_exit(data_dir, lifecycle::Exit::Shutdown);
            info!("shutdown complete");
            Ok(())
        }
        // Another kimmyd holds the directory: nothing in it is ours to
        // write, and `run` has already logged it.
        (Err(e), Ok(())) if e.downcast_ref::<lifecycle::InUse>().is_some() => Err(e),
        (Err(e), Ok(())) if lifecycle::store_in_use(&e) => {
            lifecycle::leave(data_dir);
            info!(error = format!("{e:#}"), "exiting on an error");
            Err(e)
        }
        // No hold on the directory (the filesystem cannot lock), and the start
        // failed before it opened the store: it cannot know the directory is
        // its own, and a live node's may be, so it puts back what it set aside
        // and writes nothing.
        (Err(e), Ok(())) if !locked && e.downcast_ref::<BeforeOpen>().is_some() => {
            lifecycle::leave(data_dir);
            info!(error = format!("{e:#}"), "exiting on an error");
            Err(e)
        }
        (Err(e), Ok(())) => {
            lifecycle::record_error(data_dir, &format!("{e:#}"));
            info!(error = format!("{e:#}"), "exiting on an error");
            Err(e)
        }
    }
}

/// How long in-flight requests get to finish once shutdown begins, on both
/// the plain and the TLS listener. At its end a request that commits in more
/// than one transaction stops before its next one (ADR-192).
///
/// Only reached when a request is still running; an idle server stops
/// immediately, which is what keeps `docker stop` returning in milliseconds.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Read the certificate and key, if TLS is configured.
///
/// Returns `None` when neither is set. The configuration layer has already
/// refused the half-configured case, so "one of the two" cannot reach here.
async fn load_tls(config: &Config) -> Result<Option<RustlsConfig>> {
    let Some((cert, key)) = config.server.tls.pair() else {
        return Ok(None);
    };

    // rustls needs a process-wide crypto provider. Installed explicitly rather
    // than left to the crate-features fallback so the choice is visible in the
    // code: `ring` is already in the build via `reqwest`, whereas the
    // `aws-lc-rs` default would add CMake and a full C build for a second
    // implementation of the same primitives. See ADR-039.
    //
    // An error means one is already installed, which is the desired end state,
    // so it is not a failure.
    kimmy_cluster::tls::install_provider();

    let tls = RustlsConfig::from_pem_file(cert, key).await.with_context(|| {
        format!("loading the TLS certificate {} and key {}", cert.display(), key.display())
    })?;
    info!(cert = %cert.display(), "TLS enabled");
    Ok(Some(tls))
}

/// Watch the certificate files and swap them in without a restart.
///
/// Two triggers, one reload (ADR-049). SIGHUP is what an operator on systemd or
/// bare metal reaches for; the poll is what works where a certificate is
/// rotated *by* something rather than by someone, such as cert-manager
/// rewriting a mounted Secret, since there is no convenient way to signal PID 1
/// of a pod. Neither covers both deployments alone.
///
/// The swap itself costs nothing: `RustlsConfig` is the live handle the running
/// acceptor reads per handshake, so connections already in flight finish under
/// the certificate they negotiated with and the next handshake gets the new one.
fn spawn_cert_reloader(
    tls: RustlsConfig,
    cert: std::path::PathBuf,
    key: std::path::PathBuf,
    metrics: kimmy_api::SharedState,
    shutdown: kimmy_task::Shutdown,
) -> tokio::task::JoinHandle<()> {
    kimmy_task::supervise("cert_reloader", shutdown.clone(), async move {
        // The baseline is taken now, so the first tick compares against what
        // was actually loaded rather than reloading once for no reason.
        let mut seen = stamps(&cert, &key).await;

        let mut hangup = Hangup::install();

        let mut ticker = tokio::time::interval(CERT_POLL_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // `interval` fires immediately; that first tick is the one we just took
        // the baseline for.
        ticker.tick().await;

        loop {
            let forced = tokio::select! {
                _ = ticker.tick() => false,
                _ = hangup.recv() => true,
            };

            let current = stamps(&cert, &key).await;
            if should_reload(forced, current, seen) {
                if forced {
                    info!("SIGHUP received, reloading the TLS certificate");
                }
                reload(&tls, &cert, &key, &metrics.metrics).await;
            }
            // Recorded whether or not the reload succeeded, and whether or not
            // one happened: a file that cannot be parsed must not be retried
            // every minute until it changes again, or one bad rotation would
            // fill the log forever. (When no reload happened, `current` already
            // equals `seen`.)
            seen = current;
        }
    })
}

/// SIGHUP, where there is such a thing.
///
/// Wrapped so the reload loop has one shape on every platform. Where the signal
/// is unavailable — a non-unix target, or a handler that would not install —
/// `recv` simply never completes and the poll carries the feature alone.
struct Hangup {
    #[cfg(unix)]
    signal: Option<tokio::signal::unix::Signal>,
}

impl Hangup {
    fn install() -> Self {
        #[cfg(unix)]
        {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()) {
                Ok(signal) => Self { signal: Some(signal) },
                Err(e) => {
                    // Degrade rather than give up the whole feature: the poll
                    // is still worth running without a signal.
                    warn!(
                        error = %e,
                        "could not install the SIGHUP handler; certificate reload is poll-only"
                    );
                    Self { signal: None }
                }
            }
        }
        #[cfg(not(unix))]
        Self {}
    }

    async fn recv(&mut self) {
        #[cfg(unix)]
        match self.signal.as_mut() {
            Some(signal) => {
                signal.recv().await;
            }
            None => std::future::pending().await,
        }
        #[cfg(not(unix))]
        std::future::pending().await
    }
}

/// Modification times of a certificate and its key, absent when either could
/// not be read.
type Stamps = Option<(std::time::SystemTime, std::time::SystemTime)>;

/// Whether this wake-up should re-read the certificate.
///
/// An explicit SIGHUP reloads whatever is on disk, whether or not anything
/// looks different — an operator who has just replaced a file is not asking a
/// question. The timer only acts on a change, or every node would re-parse its
/// certificate once a minute forever.
///
/// Extracted from the loop so it can be tested: the loop itself runs until the
/// process ends, and the interesting part is this decision.
fn should_reload(forced: bool, current: Stamps, seen: Stamps) -> bool {
    forced || current != seen
}

/// Modification times of both files, or `None` if either could not be read.
///
/// A rotation can momentarily replace a file, so a failed stat is not an error
/// here — it compares unequal to whatever was seen last, and the reload that
/// follows reports the real problem if there is one.
async fn stamps(cert: &std::path::Path, key: &std::path::Path) -> Stamps {
    let cert = tokio::fs::metadata(cert).await.ok()?.modified().ok()?;
    let key = tokio::fs::metadata(key).await.ok()?.modified().ok()?;
    Some((cert, key))
}

/// Swap in the certificate on disk, or keep the one already serving.
///
/// A failure here must not take the node down: unlike startup, where a bad
/// certificate is fatal because there is nothing to fall back to, a serving
/// node has something that works. `reload_from_pem_file` parses the pair before
/// it stores it, so a bad or half-written pair leaves the live configuration
/// untouched — which is also what absorbs the window between writing a new
/// certificate and writing its key. See ADR-039 and ADR-049.
async fn reload(
    tls: &RustlsConfig,
    cert: &std::path::Path,
    key: &std::path::Path,
    metrics: &kimmy_api::Metrics,
) {
    match tls.reload_from_pem_file(cert, key).await {
        Ok(()) => {
            metrics.record_tls_reload(true);
            info!(cert = %cert.display(), "TLS certificate reloaded");
        }
        Err(e) => {
            metrics.record_tls_reload(false);
            warn!(
                error = %e,
                cert = %cert.display(),
                key = %key.display(),
                "could not reload the TLS certificate; keeping the one currently in use"
            );
        }
    }
}

/// How long a discovery or JWKS request may take before it is a failure.
///
/// Short on purpose. The task retries, so a slow provider costs a retry rather
/// than a task parked on a socket — and an unbounded fetch here would be a
/// background task that silently stops refreshing keys forever.
const JWKS_FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// How soon to try again after a failed fetch.
///
/// Faster than the configured interval, because the state being recovered from
/// is different: the interval keeps a working key set current, this is a node
/// that has not reached its provider at all — possibly since it started, with
/// every federated caller refused until it does.
const JWKS_RETRY_INTERVAL: Duration = Duration::from_secs(30);

/// Keep the identity provider's signing keys current, forever.
///
/// The same shape as the certificate reloader (ADR-049) and for the same
/// reason: key material rotates *by* something rather than by someone, so there
/// is nobody to signal. Two triggers, one refetch — the interval, and a nudge
/// raised when a token names a key id this node has never seen, which is what
/// makes a rotation between two ticks cost one request rather than a whole
/// interval of refusals. The nudge is rate-limited inside `Federation`, because
/// a key id is attacker-controlled.
///
/// The swap costs nothing to a request in flight: the verifier it is already
/// holding keeps working against the key set it was cloned with.
fn spawn_jwks_refresher(
    federation: Arc<kimmy_api::Federation>,
    interval: Duration,
    state: kimmy_api::SharedState,
    shutdown: kimmy_task::Shutdown,
    http: reqwest::Client,
) -> tokio::task::JoinHandle<()> {
    kimmy_task::supervise("jwks_refresher", shutdown.clone(), async move {
        let issuer = federation.issuer();

        loop {
            let wait = match fetch_jwks(&http, &issuer).await {
                Ok(keys) => {
                    let count = keys.keys.len();
                    federation.install_keys(keys);
                    state.metrics.record_jwks_refresh(true);
                    debug!(issuer, keys = count, "refreshed the identity provider's signing keys");
                    interval
                }
                Err(e) => {
                    state.metrics.record_jwks_refresh(false);
                    // Loud, because nothing about a working request reveals
                    // it: the node keeps verifying against the keys it already
                    // holds until the provider rotates, and then refuses every
                    // federated caller at once.
                    warn!(
                        issuer,
                        error = %e,
                        keys = federation.key_count(),
                        "could not refresh the identity provider's signing keys; keeping the \
                         key set already in use"
                    );
                    JWKS_RETRY_INTERVAL.min(interval)
                }
            };

            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = federation.refresh_requested() => {
                    debug!(issuer, "a token named an unknown signing key; re-fetching early");
                }
            }
        }
    })
}

/// The HTTP client used for discovery and JWKS.
///
/// Its own, not the one webhooks use: the timeouts differ, and an identity
/// provider is not an endpoint a caller registered.
pub(crate) fn jwks_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(JWKS_FETCH_TIMEOUT)
        .build()
        .context("building the HTTP client for OIDC discovery")
}

/// Where a provider publishes its discovery document.
///
/// Built by concatenation rather than by URL joining, because that is what
/// RFC 8414 says the location is: the well-known path appended to the issuer,
/// which for an issuer with a path component is *not* what joining produces.
pub(crate) fn discovery_url(issuer: &str) -> String {
    format!("{}/.well-known/openid-configuration", issuer.trim_end_matches('/'))
}

/// The key-set URI a discovery document names, once the document is shown to
/// belong to the issuer it was fetched for.
///
/// **Two checks, and neither is ceremony.**
///
/// The `issuer` member must equal the issuer that was asked for. OpenID
/// Connect Discovery §4.3 and RFC 8414 §3.3 both make this a MUST, and it is
/// the step that binds a document to the identity the node actually trusts:
/// without it, anything that can answer for the well-known path — a redirect
/// followed silently, a stale CDN entry, a hijacked DNS record — chooses the
/// signing keys this node will accept tokens against, which is the whole trust
/// root. The verifier still matches `iss` on every token, so a substituted
/// document cannot by itself authorize anybody; what it can do is point the
/// refresher at a key set an attacker holds the private half of, and then the
/// `iss` match is satisfied too.
///
/// `jwks_uri` must be https, for the reason the issuer itself must be
/// (`OidcConfig::validate`): the key set *is* the trust root, and one fetched
/// over plaintext can be replaced in transit by anyone on the path.
///
/// Pure and separate from the fetch so both can be tested without a network:
/// the failures worth pinning are all about the document's contents.
fn jwks_uri_from<'a>(document: &'a serde_json::Value, issuer: &str, url: &str) -> Result<&'a str> {
    let named = document
        .get("issuer")
        .and_then(|v| v.as_str())
        .with_context(|| format!("the discovery document at {url} names no issuer"))?;
    // Byte-for-byte, exactly as `iss` is matched on a token. RFC 8414 §3.3
    // says the comparison is on the literal string, and a document naming a
    // near-miss is the case this is here to catch.
    if named != issuer {
        anyhow::bail!(
            "the discovery document at {url} says its issuer is {named:?}, not {issuer:?}. \
             A provider's metadata must name the issuer it was fetched for (OpenID Connect \
             Discovery §4.3, RFC 8414 §3.3); a document that does not is either the wrong \
             provider or one substituted on the way here, and its jwks_uri decides which \
             signing keys this node trusts. Check auth.oidc.issuer against what the provider \
             publishes."
        );
    }

    let jwks_uri = document
        .get("jwks_uri")
        .and_then(|v| v.as_str())
        .with_context(|| format!("the discovery document at {url} names no jwks_uri"))?;
    if !is_secure_url(jwks_uri) {
        anyhow::bail!(
            "the discovery document at {url} names a jwks_uri of {jwks_uri:?}, which is not \
             https. The key set is what every federated token is verified against, so fetching \
             it over plaintext would let anyone on the network path choose the keys this node \
             trusts. Only a loopback address is exempt."
        );
    }
    Ok(jwks_uri)
}

/// Whether a URL is one credentials or keys may safely travel over.
///
/// https, or plain http to **loopback**. The exemption is the same one
/// RFC 8252 §7.3 makes for native applications and browsers make for secure
/// contexts, and it rests on the same fact: there is no network path to be on
/// between a process and itself, so the attack the https requirement exists to
/// stop cannot happen. Without it a stub or a locally-run provider would be
/// untestable and undevelopable against, which is a good way to have the check
/// removed later by somebody who only sees it getting in the way.
///
/// The host is parsed rather than matched as a prefix, deliberately.
/// `http://127.0.0.1.attacker.example` starts with a loopback address and is
/// not one, and `http://127.0.0.1@attacker.example` is userinfo — the host is
/// what follows the `@`. Both are refused.
fn is_secure_url(url: &str) -> bool {
    if url.starts_with("https://") {
        return true;
    }
    let Some(rest) = url.strip_prefix("http://") else { return false };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    // Everything before an `@` is userinfo, so a host that appears there is
    // not the host being reached.
    let authority = authority.rsplit('@').next().unwrap_or("");
    let host = match authority.strip_prefix('[') {
        // An IPv6 literal is bracketed, and the port comes after the bracket.
        Some(bracketed) => bracketed.split(']').next().unwrap_or(""),
        None => authority.split(':').next().unwrap_or(""),
    };
    match host.parse::<std::net::IpAddr>() {
        Ok(ip) => ip.is_loopback(),
        // Not resolved: a name that resolves to loopback elsewhere is not
        // treated as loopback, because this cannot know that and guessing
        // would make the rule depend on DNS.
        Err(_) => host.eq_ignore_ascii_case("localhost"),
    }
}

/// Fetch the provider's current signing keys, through discovery.
///
/// Discovery every time rather than the JWKS URI being remembered: a provider
/// is allowed to move it, and one extra request every few minutes is not worth
/// a cache that can go stale in a way nothing would report.
#[tracing::instrument(name = "oidc.jwks_refresh", skip_all, fields(
    issuer = %issuer,
    otel.kind = "client",
    keys = tracing::field::Empty,
))]
pub(crate) async fn fetch_jwks(http: &reqwest::Client, issuer: &str) -> Result<JwkSet> {
    // The issuer is on the span deliberately, unlike a database name: it is an
    // operator's own identity provider, it is already in every log line this
    // task writes, and without it a refresh failure in a trace says only that
    // *something* could not be reached. The failure this span exists for is
    // the quiet one — a node that keeps verifying perfectly against the keys
    // it holds until the provider rotates, and then refuses every federated
    // caller at once (ADR-064).
    let url = discovery_url(issuer);
    let document: serde_json::Value = http
        .get(&url)
        .send()
        .await
        .with_context(|| format!("fetching the discovery document from {url}"))?
        .error_for_status()
        .with_context(|| format!("fetching the discovery document from {url}"))?
        .json()
        .await
        .with_context(|| format!("parsing the discovery document from {url}"))?;

    let jwks_uri = jwks_uri_from(&document, issuer, &url)?;

    let keys: JwkSet = http
        .get(jwks_uri)
        .send()
        .await
        .with_context(|| format!("fetching the key set from {jwks_uri}"))?
        .error_for_status()
        .with_context(|| format!("fetching the key set from {jwks_uri}"))?
        .json()
        .await
        .with_context(|| format!("parsing the key set from {jwks_uri}"))?;

    // An empty set is treated as a failed fetch, not as a successful one that
    // happens to trust nothing. Installing it would replace a working key set
    // with one that refuses every token — a provider mid-deploy must not be
    // able to lock this node out.
    if keys.keys.is_empty() {
        anyhow::bail!("the key set at {jwks_uri} is empty");
    }
    tracing::Span::current().record("keys", keys.keys.len() as i64);
    Ok(keys)
}

/// Reach the identity provider once and report what happened.
///
/// What `check-config` runs. The server deliberately does *not* do this at
/// startup — it retries in the background instead — so this is the only place
/// an operator gets a straight answer about whether the provider is reachable
/// and its keys are usable, at a moment when they are watching.
pub async fn probe_oidc(oidc: &OidcConfig) -> Result<usize> {
    let issuer = oidc.issuer.as_deref().context("no issuer configured")?;
    let keys = fetch_jwks(&jwks_client()?, issuer).await?;
    Ok(keys.keys.len())
}

/// Serve the router, with or without TLS.
///
/// Both paths use `into_make_service_with_connect_info`, which is not optional:
/// it is what puts the peer address in the request extensions, and without it
/// every caller shares one rate-limit bucket — silently, since requests still
/// succeed. Both paths also shut down gracefully, because a node that drops
/// in-flight requests on SIGTERM makes every rolling restart a source of
/// client-visible errors.
async fn serve(
    (listener, memory): (tokio::net::TcpListener, ConnectionMemory),
    front: crate::front::Front,
    tls: Option<RustlsConfig>,
    signal: impl std::future::Future<Output = ()> + Send + 'static,
    drain: Duration,
    on_drain_deadline: impl FnOnce() + Send + 'static,
    on_accept_error: AcceptErrorSlot,
) -> Result<Connections> {
    // The whole service is the front: before the node's router is installed it
    // answers as an opening node does, and after, it hands every request to
    // that router (ADR-198).
    let service = axum::Router::new()
        .fallback_service(front)
        .into_make_service_with_connect_info::<std::net::SocketAddr>();

    // The drain begins at `signal` and ends `drain` after it. Plain HTTP used
    // to wait for every in-flight request however long it took, so a request
    // that never finished held the process up until the supervisor killed it
    // (ADR-192).
    let (drain_begun, drain_started) = tokio::sync::oneshot::channel::<()>();
    let signal = async move {
        signal.await;
        let _ = drain_begun.send(());
    };
    let deadline = async move {
        // No signal ever came: serving itself ended, and there is no drain.
        if drain_started.await.is_err() {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep(drain).await;
    };

    // Both paths run on axum-server, which ends the drain at its deadline:
    // a connection still open then, a request in flight, a client that sent
    // half its headers, one that has stopped reading, an idle HTTP/2 one, is
    // closed at its task's next poll. `axum::serve` served plain HTTP until
    // 0.40.2 and could not: at the deadline its connections' tasks ran on,
    // and waiting for them to end held a stop up to 20 s. It takes a std
    // listener, which lets the bind stay where it was — a port already in use
    // is still a startup error rather than a warning in a log nobody reads.
    let std_listener = listener.into_std().context("converting the listener")?;
    // Must stay non-blocking. `into_std` preserves the flag tokio set, and
    // axum-server re-registers the socket with the runtime — handing it a
    // blocking one panics at the first connection, not at startup.
    std_listener.set_nonblocking(true).context("configuring the listener")?;

    let handle = axum_server::Handle::new();
    // UNSUPERVISED: the shutdown watcher, whose return *is* shutdown. It must be free to
    // finish during the drain, which is exactly what a supervisor would cut short.
    tokio::spawn({
        let handle = handle.clone();
        async move {
            signal.await;
            handle.graceful_shutdown(Some(drain));
        }
    });
    // UNSUPERVISED: the drain deadline, which acts once and only during shutdown.
    tokio::spawn({
        let handle = handle.clone();
        async move {
            deadline.await;
            on_drain_deadline();
            if handle.connection_count() > 0 {
                warn!(
                    drain_secs = drain.as_secs(),
                    "requests still in flight at the drain deadline were cut off"
                );
            }
        }
    });

    let window = memory.http2_body_window();
    let listener = Accepting::from_std(std_listener, memory, on_accept_error)
        .context("preparing the listener")?;
    let mut server = axum_server::Server::<Peer>::from_listener(listener).handle(handle.clone());
    // The window of a connection is that of one body for each of its requests: were it less, the
    // bodies that wait for their turn would fill it, and those that have their turn could not come.
    server
        .http_builder()
        .http2()
        .max_concurrent_streams(HTTP2_REQUESTS)
        .initial_stream_window_size(window)
        .initial_connection_window_size(HTTP2_REQUESTS * window);
    match tls {
        Some(tls) => {
            server
                .acceptor(axum_server::tls_rustls::RustlsAcceptor::new(tls))
                .serve(service)
                .await?
        }
        None => server.serve(service).await?,
    }
    // axum-server returns at its deadline with connections' tasks told to
    // end: each ends at its next poll, and its count with it.
    Ok(Box::pin(async move {
        while handle.connection_count() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }))
}

/// A client's address, as [`Accepting`] hands it to axum-server: the address
/// type the server is generic over, so that the listener can be this node's.
#[derive(Clone, Copy, Debug)]
struct Peer(std::net::SocketAddr);

impl axum_server::Address for Peer {
    type Stream = Connection;
    type Listener = Accepting;
}

impl axum::extract::connect_info::Connected<Peer> for std::net::SocketAddr {
    fn connect_info(peer: Peer) -> Self {
        peer.0
    }
}

/// The HTTP listener, which says when it cannot accept. axum-server retries
/// a failed accept every 50 ms and says nothing, so a node out of file
/// descriptors refused every new client with no line anywhere; `axum::serve`,
/// which served plain HTTP until 0.40.2, logged it. Logged here, for both
/// paths, at most once a second.
struct Accepting {
    listener: tokio::net::TcpListener,
    /// What its connections share for their buffers.
    memory: ConnectionMemory,
    /// Told of each error that is the listener's own, for the counter. Filled
    /// once the node's metrics exist, which is after the listener is serving
    /// (ADR-198): an error before then is logged and not counted.
    on_error: AcceptErrorSlot,
    logged: std::sync::Mutex<Option<std::time::Instant>>,
}

impl Accepting {
    fn from_std(
        listener: std::net::TcpListener,
        memory: ConnectionMemory,
        on_error: AcceptErrorSlot,
    ) -> std::io::Result<Self> {
        let listener = tokio::net::TcpListener::from_std(listener)?;
        Ok(Self { listener, memory, on_error, logged: std::sync::Mutex::new(None) })
    }

    /// Say what an accept error was: a client's own (debug, not counted) or
    /// the listener's (counted, and logged at most once a second).
    fn note(&self, error: &std::io::Error) {
        // One client's connection that failed before it was accepted is
        // that client's, not the listener's: at debug, as `axum::serve`
        // skipped it, so a port scan or a health check's churn raises no
        // alarm.
        if !accept_error_is_the_listeners(error) {
            debug!(%error, "a connection failed before it was accepted");
            return;
        }
        if let Some(hook) = self.on_error.get() {
            hook(kimmy_cluster::AcceptListener::Http);
        }
        let now = std::time::Instant::now();
        let mut logged = self.logged.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if logged.is_none_or(|at| now.duration_since(at) >= Duration::from_secs(1)) {
            *logged = Some(now);
            error!(
                %error,
                "could not accept an HTTP connection; new clients are refused until \
                 this clears, and the listener keeps trying"
            );
        }
    }
}

impl axum_server::AddrListener<Connection, Peer> for Accepting {
    async fn bind_to(addr: Peer) -> std::io::Result<Self> {
        let listener = tokio::net::TcpListener::bind(addr.0).await?;
        Ok(Self {
            listener,
            memory: ConnectionMemory::of(usize::MAX),
            on_error: AcceptErrorSlot::default(),
            logged: std::sync::Mutex::new(None),
        })
    }

    async fn accept_stream(&self) -> std::io::Result<(Connection, Peer)> {
        match self.listener.accept().await {
            Ok((stream, addr)) => Ok((self.memory.connection(stream), Peer(addr))),
            Err(error) => {
                self.note(&error);
                Err(error)
            }
        }
    }

    fn get_local_addr(&self) -> std::io::Result<Peer> {
        self.listener.local_addr().map(Peer)
    }
}

use kimmy_cluster::accept_error_is_the_listeners;

/// Where the HTTP listener's accept-error counter is put once the metrics exist.
type AcceptErrorSlot = Arc<std::sync::OnceLock<kimmy_cluster::AcceptErrorHook>>;

/// The end of every HTTP connection's task, which [`serve`] hands back: the
/// drain closes what is left at its deadline, and this is when those tasks
/// have gone.
type Connections = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

fn is_loopback(addr: &std::net::SocketAddr) -> bool {
    addr.ip().is_loopback()
}

/// Start the replication listener and peer loop, unless clustering is off.
///
/// Binding happens here rather than inside the task so that a port already in
/// use is a startup failure with a clear message, not a warning in a log nobody
/// reads while the node silently never replicates.
/// The cluster tasks, plus the live member set the webhook dispatcher derives
/// ownership from.
///
/// This no longer carries an advertised address: ownership hashes node ids, and
/// this node's id exists whether or not clustering does (ADR-051).
struct Cluster {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    members: Option<kimmy_cluster::Members>,
    /// The schema-change confirmer, whose push drivers the shutdown aborts
    /// with the tasks above (ADR-191).
    confirmer: Option<Arc<kimmy_cluster::Confirmer>>,
}

/// Wait for the guard's verdict: true when this host may serve and dial, false when the guard
/// halted it.
async fn cluster_gate_open(gate: &mut tokio::sync::watch::Receiver<Option<bool>>) -> bool {
    match gate.wait_for(|verdict| verdict.is_some()).await {
        Ok(verdict) => *verdict == Some(true),
        Err(_) => false,
    }
}

/// The addresses the configured seeds name now, for a round of the guard's. Each source is
/// resolved the way the discovery loop resolves it (`dns:`, `dns-srv:`, `k8s:`, a static list, and
/// the test name server), at once and each bounded: a source that has not answered within the
/// bound names nothing in that round, and is asked again for the next. The round is told whether
/// every source resolved: one that failed, or a name that resolved to nothing, may name a member.
async fn seed_addresses(seeds: &[kimmy_cluster::SeedSource]) -> kimmy_cluster::guard_rounds::Seeds {
    const BOUND: Duration = Duration::from_secs(3);
    let mut resolving = tokio::task::JoinSet::new();
    for seed in seeds {
        // The task owns its source: a spawned future cannot borrow the slice.
        let seed = seed.clone();
        // A list that is empty names nobody; a name that gives nothing may yet name somebody.
        let listed = matches!(seed, kimmy_cluster::SeedSource::Static(_));
        // UNSUPERVISED: a lookup's panic ends that source only; the join reads it as none.
        resolving.spawn(async move { (listed, tokio::time::timeout(BOUND, seed.resolve()).await) });
    }
    let mut addresses = Vec::new();
    let mut every_source_resolved = true;
    while let Some(done) = resolving.join_next().await {
        match done {
            Ok((listed, Ok(Ok(resolved)))) => {
                every_source_resolved &= listed || !resolved.is_empty();
                addresses.extend(resolved);
            }
            // It failed, ran out of time or panicked.
            _ => every_source_resolved = false,
        }
    }
    kimmy_cluster::guard_rounds::Seeds { addresses, every_source_resolved }
}

/// What a passed guard lets go (ADR-274), made where the cluster is started so that nothing else
/// holds the means to.
struct LetIn {
    engine: Arc<Engine>,
    hold: Arc<kimmy_cluster::catchup::CatchUp>,
    /// Starts membership.
    join: tokio::sync::watch::Sender<bool>,
    /// Offers membership an address to announce this member to.
    offer: tokio::sync::mpsc::Sender<std::net::SocketAddr>,
    /// The cluster's gate: `Some(true)` lets this member dial, `Some(false)` says it is halted.
    gate: tokio::sync::watch::Sender<Option<bool>>,
}

impl LetIn {
    /// Let a passed restore in, in rule 5's order: membership starts and is offered `addresses`,
    /// then the marker is settled and the names taken, and then the hold is let go and the gate
    /// opened. A marker that cannot be written leaves the member held and the gate shut for as
    /// long as it cannot.
    async fn pass(
        self,
        addresses: Vec<std::net::SocketAddr>,
        at_pass: kimmy_cluster::guard_rounds::AtPass,
    ) {
        let LetIn { engine, hold, join, offer, gate } = self;
        let recording = Arc::clone(&hold);
        kimmy_cluster::guard_rounds::let_in(
            addresses,
            at_pass,
            move |addresses: Vec<std::net::SocketAddr>| async move {
                let _ = join.send(true);
                for address in addresses {
                    // Membership takes each; one that has stopped ends the offering.
                    if offer.send(address).await.is_err() {
                        break;
                    }
                }
            },
            move |at_pass| async move { record_the_pass(&engine, &recording, &at_pass).await },
            move || {
                hold.release_guard_hold();
                let _ = gate.send(Some(true));
            },
        )
        .await;
    }
}

/// Settle the marker as the pass says, trying again every second until it is done.
async fn record_the_pass(
    engine: &Engine,
    catch_up: &Arc<kimmy_cluster::catchup::CatchUp>,
    at_pass: &kimmy_cluster::guard_rounds::AtPass,
) {
    let mut said = false;
    while let Err(e) = kimmy_storage::blocking(|| catch_up.at_guard_pass(engine, at_pass)) {
        if !said {
            warn!(
                error = %e,
                "the mistaken-restore guard passed and the catching-up marker, or the names it \
                 puts in the replay floor file, cannot be written: this host stays held until \
                 they can, and tries every second"
            );
            said = true;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Run the mistaken-restore guard for a restored or rewound epoch (ADR-274): ask, round after
/// round, what the members the seeds name say, and whatever they name, until a round decides or
/// a running host of this node is heard. A pass starts membership, offers it every address the
/// deciding round asked, and then lets the hold go and opens the gate, in that order; a running
/// host of this node halts this one. With nothing to decide it asks for ever: no time passes it.
fn spawn_guard(
    engine: Arc<Engine>,
    members: kimmy_cluster::Members,
    config: &Config,
    secret: String,
    to_let_in: LetIn,
) {
    let data_dir = config.storage.data_dir.clone();
    let seeds: Arc<[kimmy_cluster::SeedSource]> = config.cluster.seeds.clone().into();
    // UNSUPERVISED: a one-shot that ends with its verdict, which may never come. A panic in it
    // leaves the gate closed and the hold on, which a waiting host shows by serving nothing.
    tokio::spawn(async move {
        let replace =
            kimmy_cluster::containment::read_marker_file(&data_dir).ok().and_then(|f| f.replace);
        let asking = kimmy_cluster::guard_rounds::Asking::new(
            engine.node_id(),
            &secret,
            kimmy_cluster::containment::guard_window(
                kimmy_cluster::membership::suspect_to_down_after(),
            ),
            kimmy_cluster::containment::replace_honoured(replace, engine.epoch()),
        );
        let decision = kimmy_cluster::guard_rounds::ask_until_decided(&asking, &members, || {
            let seeds = Arc::clone(&seeds);
            async move { seed_addresses(&seeds).await }
        })
        .await;
        match decision {
            kimmy_cluster::guard_rounds::Decision::Pass { offer, at_pass } => {
                // Said before anything the guard holds back is let go, so whatever a log or a
                // client shows ahead of this line was done while the guard had not passed.
                info!("the mistaken-restore guard passed; this host may join its cluster");
                to_let_in.pass(offer, at_pass).await;
            }
            kimmy_cluster::guard_rounds::Decision::LiveHost(address) => {
                warn!(
                    %address,
                    "the mistaken-restore guard found this node live at another address: this host \
                     halts itself and dials and accepts nothing; restore with `--replace` to take \
                     the node over"
                );
                kimmy_storage::blocking(|| {
                    kimmy_cluster::containment::halt_by_guard(&engine, address)
                });
                let _ = to_let_in.gate.send(Some(false));
            }
        }
    });
}

/// Write down, once, that this epoch has met a peer (ADR-274), from here and never from inside a
/// contact. **Every clustered node runs it**, guarded or not: by that bit a member that founded its
/// store still says, after a restart, that it has met somebody (the answer of one that has not
/// counts for no restore), a start knows that a member is not alone and keeps its marker, and a
/// restore that has joined is not guarded again.
fn spawn_met_recorder(engine: Arc<Engine>) {
    // UNSUPERVISED: it ends only once the write has succeeded, which may never come. A panic in it
    // leaves the bit unwritten, as a stop before the write does, and the next run's first meeting
    // writes it.
    tokio::spawn(record_met_a_peer(engine, Duration::from_secs(1)));
}

/// How often a record of the first meeting that goes on failing is said again.
const MET_WARN_EVERY: Duration = Duration::from_secs(600);

/// Wait, looking every `look`, for this epoch to have met a peer, and write that down; a write that
/// fails is made again at the next look. It ends only once the record is made.
async fn record_met_a_peer(engine: Arc<Engine>, look: Duration) {
    let mut warned: Option<std::time::Instant> = None;
    loop {
        if engine.has_met_a_peer() {
            match kimmy_storage::blocking(|| engine.persist_met_a_peer()) {
                Ok(()) => return,
                Err(e) if warned.is_none_or(|at| at.elapsed() >= MET_WARN_EVERY) => {
                    warn!(
                        error = %e,
                        "could not record that this epoch has met a peer, and trying again: until \
                         it is recorded, a restart reads this member as one that has met nobody"
                    );
                    warned = Some(std::time::Instant::now());
                }
                Err(_) => {}
            }
        }
        tokio::time::sleep(look).await;
    }
}

async fn spawn_cluster(
    engine: Arc<Engine>,
    state: kimmy_api::SharedState,
    config: &Config,
    shutdown: kimmy_task::Shutdown,
    boot: Vec<u8>,
    evaluator: crate::yielding::FactsHook,
) -> Result<Cluster> {
    if !config.cluster.enabled {
        engine.drop_spent_lives(true);
        return Ok(Cluster { tasks: Vec::new(), members: None, confirmer: None });
    }

    let secret = config.cluster.cluster_secret.clone().context(
        "cluster.enabled is set with no cluster_secret (validation should have caught this)",
    )?;

    let listener = tokio::net::TcpListener::bind(config.cluster.bind)
        .await
        .with_context(|| format!("binding the cluster listener on {}", config.cluster.bind))?;
    let local = listener.local_addr().unwrap_or(config.cluster.bind);

    // A schema change a peer pushes here (ADR-140): see `pushed_hook`.
    let on_pushed = pushed_hook(Arc::clone(&state), |state| &state.metrics);
    // A peer connection this node failed to serve, and why.
    let on_failed = serve_failed_hook(Arc::clone(&state), |state| &state.metrics);
    // An accept error that is this listener's own, and which listener.
    let on_accept_error = accept_error_hook(Arc::clone(&state), |state| &state.metrics);
    // Built before the node commits to serving. `serve_with` used to build it
    // and return on failure, which made a fatal condition fatal to that task
    // only: the node went on serving while no peer could pull from it. With
    // clustering enabled the encryption is always on and has no switch
    // (ADR-040), so a TLS that will not start is a startup failure (ADR-184).
    let cluster_tls = Arc::new(
        kimmy_cluster::tls::ClusterTls::new()
            .map_err(|e| anyhow::anyhow!("{e}"))
            .context("starting cluster TLS, which cluster.enabled requires")?,
    );
    // The live member set, made here so the replication server can record what
    // a peer says about itself and answer with this member's own block
    // (ADR-201). Only with membership: it is what a peer's block is kept in.
    let live = config.cluster.membership.then(kimmy_cluster::Members::default);
    if let Some(live) = &live {
        live.configure_lease(
            Duration::from_secs(config.cluster.sync_interval_secs),
            config.cluster.fanout,
        );
        // What a connection served here asks a peer for and applies, when this
        // member's replay of its own origin is owed (ADR-212's addendum).
        if let Some(catch_up) = state.catch_up() {
            live.set_catch_up(Arc::clone(catch_up));
        }
        live.set_facts_source(crate::facts::source(
            Arc::downgrade(&engine),
            boot,
            config.storage.ttl_interval_secs == 0,
            !config.vector.worker_enabled,
            !config.summary.worker_enabled,
            state.catch_up().cloned(),
            Some(evaluator),
        ));
    }
    // A member the mistaken-restore guard holds (ADR-274; the start takes the hold) dials nobody
    // until the guard has passed: the replication task waits on this gate. The listener serves
    // from the start, and while the hold is on it answers every dialler at once that this member
    // is undecided, and hears the dialler's report; a halted member answers nobody. The guard asks
    // the seeds and whatever they name. It takes no part in membership meanwhile. Any other member
    // passes at once.
    let hold = state.catch_up().filter(|catch_up| catch_up.held_by_guard()).cloned();
    let guarded = hold.is_some();
    let (gate_tx, gate_rx) =
        tokio::sync::watch::channel::<Option<bool>>((!guarded).then_some(true));
    let pull_wake = config.cluster.push_notify_enabled.then(kimmy_cluster::PullWake::new);
    let serve = kimmy_cluster::serve_with_wake(
        Arc::clone(&engine),
        listener,
        secret.clone(),
        Some(on_pushed),
        Some(on_failed),
        Some(on_accept_error),
        cluster_tls,
        live.clone(),
        pull_wake.clone(),
    );
    let serving = kimmy_task::supervise("replication_server", shutdown.clone(), serve);
    spawn_met_recorder(Arc::clone(&engine));

    // SWIM shares the port with replication: UDP for probes and membership,
    // TCP for oplog transfer. Bound here for the same reason as the listener —
    // a port already in use should fail at startup, not in a log line.
    let mut cluster_tasks = vec![serving];
    let mut members = None;
    let mut announce = None;

    if !config.cluster.membership {
        // Without it no member says a word of its build, so none can know that all can.
        engine.drop_spent_lives(false);
    }
    if config.cluster.membership {
        let socket = tokio::net::UdpSocket::bind(config.cluster.bind)
            .await
            .with_context(|| format!("binding the membership socket on {}", config.cluster.bind))?;

        let live = live.clone().expect("made above when membership is on");
        let advertise = advertised(local);
        live.set_own_advertise_addr(advertise);
        let (tx, feed) = kimmy_cluster::SeedFeed::channel();
        // One above the incarnation the last process here reached, recorded
        // before the task can send anything, so the peers take this member's
        // first identity at once instead of answering it until it has renewed
        // past the one they hold (ADR-242).
        let incarnation =
            kimmy_cluster::membership::IncarnationFile::begin(&config.storage.data_dir);
        // The same secret the replication handshake uses: membership is
        // authenticated too, so an unauthenticated node cannot join the member
        // set that webhook ownership is computed over (ADR-053).
        let membership = kimmy_cluster::membership::run(
            socket,
            advertise,
            engine.node_id(),
            incarnation,
            secret.clone(),
            live.clone(),
            feed,
            shutdown.clone(),
        );
        // A member the guard holds takes no part in membership until it is let in (ADR-274): it
        // answers no datagram and sends none. The socket is bound and the incarnation recorded
        // all the same, so that a start which cannot have them fails as a start. One that is
        // never let in waits here until the stop.
        let (join, joined) = tokio::sync::watch::channel(!guarded);
        cluster_tasks.push(kimmy_task::supervise("membership", shutdown.clone(), async move {
            let mut joined = joined;
            // The answer alone is kept: what the wait hands back holds a lock of the channel.
            let let_in = joined.wait_for(|joined| *joined).await.is_ok();
            if !let_in {
                std::future::pending::<()>().await;
            }
            membership.await
        }));
        members = Some(live);
        announce = Some(tx.clone());
        if let (Some(hold), Some(live)) = (hold, members.clone()) {
            let to_let_in =
                LetIn { engine: Arc::clone(&engine), hold, join, offer: tx, gate: gate_tx };
            spawn_guard(Arc::clone(&engine), live, config, secret.clone(), to_let_in);
        }
    } else {
        warn!("SWIM membership is disabled; peers come from discovery alone");
    }

    // A schema change confirms itself on every live member before its request
    // answers (ADR-140). The member set is SWIM's, so this needs membership;
    // with it off the node answers as it always did, saying nothing about
    // its peers.
    let mut confirmer = None;
    match (&members, config.cluster.ddl_confirm_timeout_secs) {
        (Some(live), secs) if secs > 0 => {
            // Weak: the state holds the confirmer through its confirmation
            // closure, and a strong reference back would keep both, and the
            // engine, alive past shutdown.
            let recorded = Arc::downgrade(&state);
            let pushed = Arc::downgrade(&state);
            let built = kimmy_cluster::Confirmer::with_hooks(
                Arc::clone(&engine),
                secret.clone(),
                live.clone(),
                kimmy_cluster::ConfirmConfig::new(Duration::from_secs(
                    config.cluster.sync_interval_secs,
                )),
                Some(Arc::new(move |outcome| {
                    if let Some(state) = recorded.upgrade() {
                        state.metrics.record_ddl_confirmation(outcome);
                    }
                })),
                Some(Arc::new(move || {
                    if let Some(state) = pushed.upgrade() {
                        state.metrics.record_ddl_confirm_push();
                    }
                })),
            );
            state.set_ddl_confirmer(ddl_confirmer(
                Arc::clone(&built),
                live.clone(),
                Duration::from_secs(secs),
                gate_rx.clone(),
            ));
            confirmer = Some(built);
        }
        (Some(_), _) => {
            info!("schema-change confirmation is off (cluster.ddl_confirm_timeout_secs = 0)")
        }
        (None, _) => {
            warn!(
                "schema-change confirmation needs membership; a createIndex will not wait for peers"
            )
        }
    }

    // Each peer's last advertised vector, which the loop keeps and the lag
    // gauge is computed from whenever it is read (ADR-175's addendum), so a
    // peer whose rounds fail still counts and the reading moves with the
    // clock.
    let lag_vectors = std::sync::Arc::new(kimmy_cluster::LagVectors::default());
    state.metrics.compute_replication_lag_with({
        let (lag, engine) = (std::sync::Arc::clone(&lag_vectors), std::sync::Arc::clone(&engine));
        std::sync::Arc::new(move || match engine.witnessed_figure() {
            Ok(witnessed) => lag.lag_ms(&witnessed, kimmy_storage::physical_now_ms()),
            // A scrape that cannot read the vector reads no lag rather than
            // failing; the storage failure has its own signals (ADR-188).
            Err(_) => 0,
        })
    });
    let replicate = kimmy_cluster::replicate(
        engine,
        kimmy_cluster::ReplicationConfig {
            // Internal, both: not a setting of kimmyd's config file.
            digest_stall: kimmy_cluster::DEFAULT_DIGEST_STALL,
            frozen_after: kimmy_cluster::FROZEN_AFTER,
            record_rounds_for_tests: false,
            seeds: config.cluster.seeds.clone(),
            secret,
            local,
            catch_up: state.catch_up().cloned(),
            expected_members: config.cluster.expected_members,
            self_recheck: kimmy_cluster::SELF_RECHECK,
            resolver: None,
            sync_interval: Duration::from_secs(config.cluster.sync_interval_secs),
            discovery_interval: Duration::from_secs(config.cluster.discovery_interval_secs),
            fanout: config.cluster.fanout,
            announce,
            // Cloned: the replication loop and the webhook dispatcher both
            // read the same live set, and `Members` is a shared handle.
            members: members.clone(),
            tombstone_retention: Duration::from_secs(config.storage.tombstone_retention_secs),
            // A stale rejoiner is a fact about a peer's vector, which only the
            // loop sees; the API keeps the record for `/v1/topology` (ADR-085).
            on_peer_staleness: Some(std::sync::Arc::new({
                let state = state.clone();
                move |node, behind_ms| state.report_peer_staleness(node, behind_ms)
            })),
            // What the loop saw that lag cannot say: rounds that failed,
            // peers backed off, schema changes refused. Pushed after every
            // tick, reached peers or not, because a tick in which every
            // round failed is the one that leaves the lag gauge at its last
            // value and the cluster looking healthy (ADR-123). Two of its
            // fields say whether the divergence check ran at all, so that
            // gauge's 0 can be told apart from silence (ADR-135).
            //
            // Handed over whole rather than unpacked into arguments here:
            // this closure is the only caller of `record_sync_round` and no
            // test covers it, so a pair of same-typed positional arguments
            // transposed on this line would compile, pass every gate, and
            // report one series under another's name until somebody read a
            // dashboard closely. There is nothing here to get in the wrong
            // order (ADR-135).
            on_round: Some(round_hook(state.clone(), |state| &state.metrics)),
            // Nothing pushed: the gauge is computed from these when read.
            on_lag: None,
            lag_vectors: Some(lag_vectors),
            divergence_repair: config.cluster.divergence_repair,
            repair_max_documents: config.cluster.repair_max_documents,
            repair_max_index_documents: config.cluster.repair_max_index_documents,
            register_repair_cooldown: Duration::from_secs(
                config.cluster.register_repair_cooldown_secs,
            ),
            push_notify_enabled: config.cluster.push_notify_enabled,
            push_notify_debounce: Duration::from_millis(config.cluster.push_notify_debounce_ms),
            pull_wake,
            on_push_notify_sent: Some(Arc::new({
                let state = Arc::downgrade(&state);
                move |n| {
                    if let Some(state) = state.upgrade() {
                        state.metrics.record_cluster_push_notify_sent(n);
                    }
                }
            })),
            on_push_notify_coalesced: Some(Arc::new({
                let state = Arc::downgrade(&state);
                move |n| {
                    if let Some(state) = state.upgrade() {
                        state.metrics.record_cluster_push_notify_coalesced(n);
                    }
                }
            })),
            on_push_notify_woke_pull: Some(Arc::new({
                let state = Arc::downgrade(&state);
                move |n| {
                    if let Some(state) = state.upgrade() {
                        state.metrics.record_cluster_push_notify_woke_pull(n);
                    }
                }
            })),
        },
    );
    let replicating = kimmy_task::supervise("replication", shutdown.clone(), {
        let mut gate = gate_rx;
        async move {
            if !cluster_gate_open(&mut gate).await {
                std::future::pending::<()>().await;
            }
            replicate.await
        }
    });
    cluster_tasks.push(replicating);

    info!(
        bind = %local,
        seeds = config.cluster.seeds.len(),
        membership = config.cluster.membership,
        "clustering enabled"
    );
    Ok(Cluster { tasks: cluster_tasks, members, confirmer })
}

/// Where a window a peer pushed here lands on this node's metrics (ADR-140).
///
/// It goes through the same batch application a pulled one does, and lands
/// on the same counters when this node cannot apply it: the member's own
/// metric must not depend on which way the change arrived. What it applies is
/// the exception, counted under `via="push"`, because how many applies the
/// pushes cost is what that series is for. A function of whatever holds the
/// metrics, rather than a closure over the node's state, so a test can hold
/// the hook the node installs to one call per pushed window.
fn pushed_hook<T: Send + Sync + 'static>(
    owner: Arc<T>,
    metrics: fn(&T) -> &kimmy_api::Metrics,
) -> kimmy_cluster::PushHook {
    Arc::new(move |outcome: &kimmy_storage::SyncOutcome| metrics(&owner).record_pushed(outcome))
}

/// Where a peer connection this node failed to serve lands on its metrics:
/// `kimmy_sync_serve_failures_total{reason}`. A function, for the reason
/// `pushed_hook` is one.
fn serve_failed_hook<T: Send + Sync + 'static>(
    owner: Arc<T>,
    metrics: fn(&T) -> &kimmy_api::Metrics,
) -> kimmy_cluster::ServeFailHook {
    Arc::new(move |reason| metrics(&owner).record_sync_serve_failure(reason))
}

/// Where an accept error that was a listener's own lands on its metrics:
/// `kimmy_accept_errors_total{listener}`. A function, for the reason
/// `pushed_hook` is one.
fn accept_error_hook<T: Send + Sync + 'static>(
    owner: Arc<T>,
    metrics: fn(&T) -> &kimmy_api::Metrics,
) -> kimmy_cluster::AcceptErrorHook {
    Arc::new(move |listener| metrics(&owner).record_accept_error(listener))
}

/// Where a tick of the replication loop lands on this node's metrics: what
/// the loop saw that lag cannot say. See the call site, and `pushed_hook` for
/// why it is a function.
fn round_hook<T: Send + Sync + 'static>(
    owner: Arc<T>,
    metrics: fn(&T) -> &kimmy_api::Metrics,
) -> kimmy_cluster::RoundHook {
    Arc::new(move |report: kimmy_cluster::RoundReport| metrics(&owner).record_sync_round(&report))
}

/// What one member's answer to a schema-change push makes it, in the
/// confirmation a client reads.
#[derive(Debug, PartialEq, Eq)]
enum Pushed {
    Confirmed,
    Refused,
    /// Anti-entropy carries the change; the reason says why it is not here yet.
    Pending(String),
}

/// Sort how one member's confirmation ended, and say so in the log, at the
/// level each case had when every change was pushed on its own.
fn classify(
    addr: std::net::SocketAddr,
    node: kimmy_core::NodeId,
    resolution: kimmy_cluster::Resolution,
) -> Pushed {
    use kimmy_cluster::{ConfirmOutcome, Resolution};
    match resolution {
        Resolution::Confirmed => Pushed::Confirmed,
        Resolution::Refused => {
            warn!(peer = %addr, node = %node, "a member could not apply a schema change pushed to it");
            Pushed::Refused
        }
        // Neither is a failure: the window could not reach the change, or a
        // purge of the name is still running there (ADR-189).
        Resolution::Pending { outcome: ConfirmOutcome::Unreached, reason } => {
            info!(
                peer = %addr,
                node = %node,
                %reason,
                "a member was not pushed a schema change; anti-entropy will carry it"
            );
            Pushed::Pending(reason)
        }
        Resolution::Pending { outcome: ConfirmOutcome::Purging, reason } => {
            info!(
                peer = %addr,
                node = %node,
                "a member is still purging a drop of this name; the creation reaches it once \
                 that is done"
            );
            Pushed::Pending(reason)
        }
        Resolution::Pending { reason, .. } => {
            warn!(
                peer = %addr,
                node = %node,
                %reason,
                "a member did not confirm a schema change; anti-entropy will carry it"
            );
            Pushed::Pending(reason)
        }
    }
}

/// Why a schema change's confirmation names every member pending while the guard has not passed.
const GUARD_NOT_PASSED: &str =
    "this member's mistaken-restore guard has not passed, so nothing is sent to peers yet";

/// How this node confirms a schema change on its live members (ADR-140).
///
/// Asks the node's [`kimmy_cluster::Confirmer`] for every member at once, and
/// waits for each, bounded by `deadline` per member, so the request waits
/// about as long as the slowest member takes rather than the sum. The
/// confirmer keeps at most one push in flight per member and resolves each
/// change by the first answered window that covers it (ADR-191): a burst of
/// creates costs each member about one apply per create, not one per window
/// per create. A member that took the change is confirmed; one that could
/// not apply it is refused, and counted the refusal itself; anything else is
/// pending, with the reason. Anti-entropy still carries the change to all of
/// them, as it always did; what the push adds is the response meaning what a
/// client reads it to mean.
fn ddl_confirmer(
    confirmer: Arc<kimmy_cluster::Confirmer>,
    members: kimmy_cluster::Members,
    deadline: Duration,
    gate: tokio::sync::watch::Receiver<Option<bool>>,
) -> kimmy_api::DdlConfirmer {
    Arc::new(move |entry: kimmy_core::OplogEntry, cap: Option<Duration>| {
        let confirmer = Arc::clone(&confirmer);
        let members = members.clone();
        // The mistaken-restore guard exists to stop a fresh epoch from reaching peers before it
        // passes, and a confirmation reaches them: until the gate is open (the guard waits, or
        // halted this host) every member is pending, named at once, and none is dialled. The change
        // is committed here and anti-entropy carries it later.
        if *gate.borrow() != Some(true) {
            let mut found = kimmy_api::DdlConfirmation::default();
            for (_, node) in members.entries() {
                found.pending.push((node, GUARD_NOT_PASSED.to_string()));
            }
            found.pending.sort();
            return Box::pin(std::future::ready(found));
        }
        // The request's own deadline, when it is sooner: what no member has
        // answered by then is pending, not a request abandoned.
        let deadline = cap.map_or(deadline, |cap| deadline.min(cap));
        if deadline.is_zero() {
            // No time left: every member pending, and a future that is ready
            // when first polled, so the committed change is answered in that
            // same poll. Anything that awaited here — a JoinSet, a zero
            // sleep — could return pending, and then the request's own
            // deadline, already passed, answered it "abandoned".
            let mut found = kimmy_api::DdlConfirmation::default();
            for (addr, node) in members.entries() {
                if let Pushed::Pending(reason) =
                    classify(addr, node, confirmer.pending_without_waiting())
                {
                    found.pending.push((node, reason));
                }
            }
            found.pending.sort();
            return Box::pin(std::future::ready(found));
        }
        Box::pin(async move {
            let mut asked = tokio::task::JoinSet::new();
            for (addr, node) in members.entries() {
                let entry = entry.clone();
                // Made before it is spawned, so a request gone before the
                // task first runs is still counted (ADR-191).
                let waiting = confirmer.confirm(addr, node, entry, deadline);
                // One wait per member in a JoinSet this request awaits. The
                // push it waits on belongs to the confirmer's driver for that
                // member, which the node's shutdown aborts.
                // UNSUPERVISED: a panic here must not stop the node; the loop below logs it and anti-entropy carries the entry.
                // The stop does not wait for it: it only awaits its answer and
                // runs no storage step, so it is never mid-poll when the
                // runtime shuts down (see `start_and_serve`).
                asked.spawn(async move { (addr, node, waiting.await) });
            }
            let mut found = kimmy_api::DdlConfirmation::default();
            while let Some(joined) = asked.join_next().await {
                let (addr, node, resolution) = match joined {
                    Ok(answered) => answered,
                    Err(e) => {
                        warn!(
                            error = %e,
                            "a schema-change confirmation task ended without answering, so that \
                             member is not in this confirmation; anti-entropy will carry the change"
                        );
                        continue;
                    }
                };
                match classify(addr, node, resolution) {
                    Pushed::Confirmed => found.confirmed.push(node),
                    Pushed::Refused => found.refused.push(node),
                    Pushed::Pending(reason) => found.pending.push((node, reason)),
                }
            }
            // Deterministic order, whatever order the members answered in.
            found.confirmed.sort();
            found.refused.sort();
            found.pending.sort();
            found
        })
    })
}

/// The address peers should use to reach this node.
///
/// A wildcard bind is a listening instruction, not an identity: announcing
/// `0.0.0.0` would tell the cluster to probe an address that routes nowhere.
/// Falling back to loopback keeps a single-host cluster working, and a real
/// deployment binds an address it can be reached on.
fn advertised(bind: std::net::SocketAddr) -> std::net::SocketAddr {
    if bind.ip().is_unspecified() {
        let mut resolved = bind;
        resolved.set_ip(std::net::Ipv4Addr::LOCALHOST.into());
        warn!(%bind, advertised = %resolved, "cluster bind is a wildcard; advertising loopback");
        resolved
    } else {
        bind
    }
}

/// TTL expiry, supervised as `ttl_expiry`.
///
/// Ownership is rendezvous-hashed per collection among the members known to
/// hold its TTL index and able to expire (ADR-201), so once the members' blocks
/// have settled one member expires a given collection and one expired document
/// produces one delete cluster-wide rather than one per member. Two windows are
/// wider, and stated in the ADR: a member whose sync contacts fail while SWIM
/// keeps it up, and a member holding more TTL collections than a block lists.
///
/// With expiry switched off (`storage.ttl_interval_secs = 0`) the task is still
/// spawned, and only checks which collections this member holds a TTL index on
/// and nobody can expire, and says so: such a member is never a candidate, so it
/// is the one that can see a collection with none (`expiry::watch_unowned`).
fn spawn_expiry(
    state: kimmy_api::SharedState,
    members: Option<kimmy_cluster::Members>,
    ttl_interval_secs: u64,
    shutdown: kimmy_task::Shutdown,
    cell: &'static kimmy_storage::class_step::ClassCell,
) -> tokio::task::JoinHandle<()> {
    let me = state.engine.node_id();
    if ttl_interval_secs == 0 {
        warn!("TTL expiry is disabled; documents with an expiry policy will not be removed");
        return kimmy_task::supervise("ttl_expiry", shutdown, async move {
            kimmy_storage::class_step::scope(
                cell,
                kimmy_api::expiry::watch_unowned(state, me, members),
            )
            .await;
        });
    }
    let interval = Duration::from_secs(ttl_interval_secs);
    let class_shutdown = shutdown.clone();
    kimmy_task::supervise("ttl_expiry", shutdown, async move {
        // Scoped to this task alone (ADR-213): see `class_step`.
        kimmy_storage::class_step::scope(
            cell,
            kimmy_api::expiry::run(state, me, members, interval, class_shutdown),
        )
        .await;
    })
}

/// Which embedded collections this member owns: the rendezvous function over
/// the live members that may own embeddings by what they say about themselves
/// (ADR-201), not one that is catching up and not one whose worker is switched
/// off. **Nothing at all while the catching-up marker is set** (ADR-202): a live
/// embedding write from a stale copy is the same last-writer-wins hazard as an
/// expiry, so the marker outranks the member set, and covers a clustered member
/// that has no membership to carry the bit.
///
/// **`None` with no clustering**: the worker then installs no check and owns
/// everything, as it always did. A check that answered yes to everything would
/// make every collection a first sight to rescan at each start, for a gap a lone
/// member cannot have, since it never defers.
fn embedding_owner_check(
    me: kimmy_core::NodeId,
    members: Option<kimmy_cluster::Members>,
    catch_up: Option<Arc<kimmy_cluster::catchup::CatchUp>>,
    clustered: bool,
) -> Option<kimmy_vector::OwnerCheck> {
    if members.is_none() && !clustered {
        return None;
    }
    let owners = kimmy_api::ownership::Owners::over(me, members).gated_by(catch_up);
    Some(Box::new(move |key| owners.owns_embedding(key)))
}

fn summary_owner_check(
    me: kimmy_core::NodeId,
    members: Option<kimmy_cluster::Members>,
    catch_up: Option<Arc<kimmy_cluster::catchup::CatchUp>>,
    clustered: bool,
) -> Option<kimmy_summary::OwnerCheck> {
    if members.is_none() && !clustered {
        return None;
    }
    let owners = kimmy_api::ownership::Owners::over(me, members).gated_by(catch_up);
    Some(Arc::new(move |key| owners.owns_summary(key)))
}

/// Start the thread that makes the store's checkpoints (ADR-305), so that the commit log can use its files again. At the stop's
/// signal it makes the last one, while the requests in progress drain, and ends.
///
/// A thread and not a task: it waits for the disk, and a stalled runtime must not keep the log from being let go.
fn spawn_checkpointer(engine: Arc<Engine>, shutdown: kimmy_task::Shutdown) -> Result<()> {
    let thread = kimmy_task::supervise_thread("checkpointer", shutdown, move || {
        if let Err(error) = engine.keep_checkpoints() {
            // The storage's failure stops the process by itself (ADR-188).
            assert!(engine.storage_failed().is_some(), "no checkpoint can be made: {error}");
            warn!(%error, "no checkpoint is made any more: the storage has failed");
        }
    })
    .context("starting the thread that makes checkpoints")?;
    // Not joined: it holds the engine, which the close waits for.
    drop(thread);
    Ok(())
}

/// Start the drop purger (ADR-189): what a collection drop held is removed
/// here, after the drop has answered, a chunk per commit. Always, whatever
/// `storage.gc_interval_secs` says: it looks for owed rows on its own, and a
/// drop's rows must not wait for a retention pass that may never run.
fn spawn_drop_purger(
    engine: Arc<Engine>,
    shutdown: kimmy_task::Shutdown,
) -> tokio::task::JoinHandle<()> {
    kimmy_task::supervise("drop_purger", shutdown.clone(), async move {
        // Every error it returns has re-queued its id, and is retried in
        // place; `kimmy_task_retries_total{task="drop_purger"}` counts them.
        // Returning from `forever` is a death, as for the embedding worker.
        let mut retry =
            kimmy_task::Retry::new("drop_purger", DROP_PURGER_RETRY_FIRST, DROP_PURGER_RETRY_MAX);
        let mut engine = engine;
        retry
            .forever(&shutdown, &mut engine, |engine| {
                Box::pin(Arc::clone(engine).run_drop_purger())
            })
            .await;
    })
}

/// Start the scan that abandons the stages of this member's own origin that no binding names (ADR-272, decision 9): a writer that stopped
/// or crashed between a stage's creation and its binding leaves one. It runs only while the catch-up says abandons may run: this run has
/// decided the replay of its own origin and that replay has settled (or clustering is off), the catching-up marker is clear, and the guard
/// does not hold the member. A writer put back to an earlier copy of its store under the same epoch finds a stage it bound unbound until
/// the replay brings the binding back, and an abandon before that would bury a stage every other member serves. It runs again at every
/// wake of the gate, since a replay or a whole-database pull can bring back a stage the store did not hold at the open. It leaves a
/// stage this run made: that is a `$out` of this process, which binds or abandons it itself. Each abandon asks again under the writer,
/// and reads the gate there, immediately before its mint.
fn spawn_stage_abandoner(
    engine: Arc<Engine>,
    shutdown: kimmy_task::Shutdown,
    catch_up: Arc<kimmy_cluster::catchup::CatchUp>,
) -> tokio::task::JoinHandle<()> {
    kimmy_task::supervise("stage_abandoner", shutdown, async move {
        let mut gate = catch_up.subscribe_abandon_gate();
        let mut orphans = engine.subscribe_stage_orphans();
        loop {
            catch_up.abandons_allowed().await;
            // a wake during the scan runs it again
            gate.borrow_and_update();
            orphans.borrow_and_update();
            let (scanned, gated) = (Arc::clone(&engine), Arc::clone(&catch_up));
            let mut left = 0;
            match kimmy_storage::blocking(move || kimmy_cluster::stage_scan::pass(&scanned, &gated))
            {
                Ok(pass) => {
                    left = pass.left;
                    if pass.abandoned > 0 {
                        info!(
                            abandoned = pass.abandoned,
                            "abandoned stages of this member's origin that no binding names"
                        )
                    }
                }
                Err(kimmy_storage::StorageError::Stopping(reason)) => {
                    debug!(%reason, "the stage scan ended: this node is shutting down");
                }
                Err(e) => {
                    warn!(error = %e, "the scan for unbound stages failed; it runs again at the gate's next wake");
                }
            }
            // A stage left because this member's own stamps are refused is abandoned once they are not, and nothing wakes the gate
            // then: the pass is asked again after a delay while one stands.
            let retry = async {
                if left > 0 {
                    tokio::time::sleep(STAGE_SCAN_RETRY).await
                } else {
                    std::future::pending::<()>().await
                }
            };
            tokio::select! {
                woken = gate.changed() => {
                    if woken.is_err() {
                        // the catch-up outlives every task; were it gone, nothing would wake this scan again
                        std::future::pending::<()>().await;
                    }
                }
                woken = orphans.changed() => {
                    if woken.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
                () = retry => {}
            }
        }
    })
}

/// How long the stage scan waits before it asks again for a stage it took and could not abandon.
const STAGE_SCAN_RETRY: Duration = Duration::from_secs(5);

/// Start the retention collector, and run the one-time background unbound-stage byte measurement
/// at node start (even when retention collection is disabled).
///
/// No history is removed from a member its mistaken-restore guard holds (ADR-274): no pass runs
/// while the hold is on, and the first one after it is a whole interval away, which is what a
/// restore that has just been let in has to catch up and send what its webhooks are owed before
/// a pass can remove it.
fn spawn_collector(
    engine: Arc<Engine>,
    config: &Config,
    shutdown: kimmy_task::Shutdown,
    catch_up: Arc<kimmy_cluster::catchup::CatchUp>,
) -> Option<tokio::task::JoinHandle<()>> {
    let gc_interval_secs = config.storage.gc_interval_secs;
    if gc_interval_secs == 0 {
        warn!("retention collection is disabled; the oplog and tombstones will grow without bound");
    }

    let interval = Duration::from_secs(gc_interval_secs);
    let policy = RetentionPolicy::new(
        config.storage.oplog_retention_secs,
        config.storage.tombstone_retention_secs,
    );

    Some(kimmy_task::supervise("retention_collector", shutdown.clone(), async move {
        // Measure persisted unbound-stage bytes once in the background right after start so
        // `kimmy_out_unbound_stage_bytes` reflects persisted stages promptly without blocking
        // `Engine::open` or `/readyz`. Fast-paths to a no-op when no unbound stages exist at open,
        // and honours `WalkScope::Background` so a shutdown stops the walk immediately.
        let measured = Arc::clone(&engine);
        match kimmy_storage::blocking(move || {
            measured.measure_unbound_stage_bytes(kimmy_storage::WalkScope::Background)
        }) {
            Ok(()) => {}
            Err(kimmy_storage::StorageError::Stopping(reason)) => {
                debug!(
                    %reason,
                    "startup unbound-stage byte measurement ended: this node is shutting down"
                );
            }
            Err(e) => {
                warn!(
                    error = %e,
                    "could not measure unbound stage bytes at start; the gauge keeps 0 until the next retention pass"
                );
            }
        }
        if gc_interval_secs == 0 {
            std::future::pending::<()>().await;
        }
        // A sleep of the whole interval *after* each pass, not a ticker. A
        // pass that overruns the interval must not be followed by the next
        // one at once: a ticker's default catches up on every missed tick
        // immediately, which ran passes back to back on a member whose pass
        // took longer than the interval and left its writer held almost
        // continuously (ADR-151) — and its `Delay` behaviour still fires the
        // one tick that was already due the moment the late pass ends, so a
        // pass that always overruns would still chain. Sleeping after the
        // pass is the only schedule under which the writer is guaranteed a
        // full interval free between passes. It also means nothing collects
        // during start-up, while the node is still opening for business.
        // The unique-violations table is completed here when the open found it
        // behind (ADR-200), **interleaved with the passes and never before
        // them**: a step reads a bounded stretch of the oplog outside the writer
        // and takes the writer only to record what it found, and a pass that is
        // due runs between two steps, so a long backfill cannot hold retention
        // off. A stop ends the backfill; an error is logged and leaves
        // `/violations` on the oplog walk until the next start.
        let mut backfilling = !engine.violations_table_ready();
        // When the next pass is due: never while the guard holds this member.
        let mut next_pass =
            (!catch_up.held_by_guard()).then(|| tokio::time::Instant::now() + interval);
        loop {
            if next_pass.is_none() && !catch_up.held_by_guard() {
                next_pass = Some(tokio::time::Instant::now() + interval);
            }
            if backfilling {
                let step = kimmy_storage::blocking(|| {
                    engine.violations_backfill_step(kimmy_storage::ExamineBudget::serve())
                });
                match step {
                    Ok(step) if step.done => {
                        backfilling = false;
                        info!(
                            rows = engine.violations_snapshot().backfilled_rows,
                            "the unique-violations table is complete"
                        );
                    }
                    Ok(_) => {
                        // A pause between steps, ended early by a pass coming
                        // due, so the pass is not delayed by it.
                        let pause = tokio::time::Instant::now() + Duration::from_millis(50);
                        tokio::time::sleep_until(next_pass.map_or(pause, |due| due.min(pause)))
                            .await;
                    }
                    Err(kimmy_storage::StorageError::Stopping(reason)) => {
                        debug!(%reason, "the violations backfill ended: this node is shutting down");
                        backfilling = false;
                    }
                    Err(e) => {
                        warn!(
                            error = %e,
                            "completing the unique-violations table failed; /violations walks the \
                             oplog until the next start"
                        );
                        backfilling = false;
                    }
                }
                if next_pass.is_none_or(|due| tokio::time::Instant::now() < due) {
                    continue;
                }
            } else {
                let Some(due) = next_pass else {
                    catch_up.guard_released().await;
                    continue;
                };
                tokio::time::sleep_until(due).await;
            }
            let started = std::time::Instant::now();
            // A pass reads whole tables; on a cold cache that is minutes of
            // disk, and a worker thread must not be held for it.
            let result = kimmy_storage::blocking(|| engine.collect_garbage(policy));
            let elapsed = started.elapsed();
            match result {
                // A failed pass is not fatal — the garbage is still there and
                // the next tick will find it — so it is logged and retried
                // rather than taking the node down.
                // Ended at the stop, which is not a failure: the next start's
                // pass finds the same garbage.
                Err(kimmy_storage::StorageError::Stopping(reason)) => {
                    debug!(%reason, "retention pass ended: this node is shutting down");
                }
                Err(e) => warn!(error = %e, "retention pass failed"),
                Ok(outcome) if outcome.is_empty() => {}
                Ok(outcome) => info!(
                    oplog = outcome.oplog_removed,
                    tombstones = outcome.tombstones_removed,
                    elapsed_ms = elapsed.as_millis() as u64,
                    "collected expired records"
                ),
            }
            if elapsed >= interval {
                warn!(
                    elapsed_secs = elapsed.as_secs(),
                    interval_secs = interval.as_secs(),
                    "a retention pass took longer than storage.gc_interval_secs; the next \
                     runs a full interval after this one finished"
                );
            }
            next_pass = Some(tokio::time::Instant::now() + interval);
        }
    }))
}

/// Create the bootstrap superuser on first start.
fn bootstrap_users(engine: &Engine, config: &Config) -> Result<()> {
    let store = UserStore::open(engine).context("opening the user store")?;
    let password = config
        .auth
        .root_password
        .as_deref()
        .context("no root password configured (validation should have caught this)")?;

    if store.bootstrap_root(engine, &config.auth.root_user, password)? {
        info!(user = %config.auth.root_user, "bootstrapped the superuser");
    }
    Ok(())
}

/// The shutdown signal, heard from the bind on (ADR-198).
///
/// The handler is installed when the listener is bound, before the store
/// opens, and what it does with a signal is fixed here: **announce the stop
/// first** (`on_signal`), and only then let the waiters go. The announcement
/// has to happen before anything drains, because every supervised task reads it
/// to tell a stop from a death, and putting it here makes the ordering
/// structural: there is no path from the signal to a drained server that skips
/// it. A signal that comes while the store is still opening has nothing to
/// announce to yet; the announcement is made the moment one is registered.
/// The open in progress is asked to stop at its next safe point.
struct EarlySignal {
    state: std::sync::Mutex<EarlyState>,
    fired: tokio::sync::watch::Sender<bool>,
}

#[derive(Default)]
struct EarlyState {
    fired: bool,
    announce: Option<Box<dyn FnOnce() + Send>>,
}

impl EarlySignal {
    fn install() -> Arc<Self> {
        let (fired, _) = tokio::sync::watch::channel(false);
        let signal = Arc::new(Self { state: Default::default(), fired });
        // UNSUPERVISED: the signal listener, whose return is the stop itself;
        // there is nothing for a supervisor to restart or to say.
        tokio::spawn({
            let signal = Arc::clone(&signal);
            async move {
                shutdown_signal().await;
                signal.fire();
            }
        });
        signal
    }

    fn fire(&self) {
        // `fired` before the open is asked to stop: a migration that sees the
        // request unwinds at once, and `start_and_serve` reads `signalled()` on
        // the error it returns. With the order the other way round, that read
        // could find it unset, and a stop honoured would be recorded as a failed
        // start.
        let announce = {
            let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            state.fired = true;
            state.announce.take()
        };
        kimmy_storage::request_open_stop();
        if let Some(announce) = announce {
            announce();
        }
        self.fired.send_replace(true);
    }

    /// Run `announce` at the signal, or now if it has come.
    fn on_signal(&self, announce: impl FnOnce() + Send + 'static) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.fired {
            drop(state);
            announce();
        } else {
            state.announce = Some(Box::new(announce));
        }
    }

    fn signalled(&self) -> bool {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).fired
    }

    /// Resolves once the stop has been announced.
    fn wait(self: &Arc<Self>) -> impl std::future::Future<Output = ()> + Send + 'static {
        let mut rx = self.fired.subscribe();
        async move {
            let _ = rx.wait_for(|fired| *fired).await;
        }
    }
}

/// The HTTP server, running from the bind: awaited where serving is awaited,
/// and aborted if it is dropped, as it is when a start fails after the bind.
struct ServerTask(Option<tokio::task::JoinHandle<Result<Connections>>>);

impl ServerTask {
    fn start(
        server: impl std::future::Future<Output = Result<Connections>> + Send + 'static,
    ) -> Self {
        // UNSUPERVISED: the HTTP server, whose end is serving's end and is
        // awaited by the run itself (`ServerTask` as a future).
        Self(Some(tokio::spawn(server)))
    }
}

impl std::future::Future for ServerTask {
    type Output = Result<Connections>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let Some(handle) = self.0.as_mut() else {
            return std::task::Poll::Ready(Err(anyhow::anyhow!(
                "the HTTP server was polled twice"
            )));
        };
        match std::pin::Pin::new(handle).poll(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(joined) => {
                self.0 = None;
                std::task::Poll::Ready(
                    joined.unwrap_or_else(|e| {
                        Err(anyhow::anyhow!("the HTTP server task ended: {e}"))
                    }),
                )
            }
        }
    }
}

impl Drop for ServerTask {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// Resolve on SIGINT or SIGTERM.
///
/// SIGTERM matters most — it is what Docker and Kubernetes send, and ignoring it
/// means a hard kill after the grace period.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(e) => {
                warn!(error = %e, "could not install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    info!("shutdown signal received, draining");
}

#[cfg(test)]
mod http2_tests;

#[cfg(test)]
mod tests {
    /// U1's bound reaches the engine from the configuration: the value in the file, not the default.
    #[test]
    fn the_configured_clock_skew_reaches_the_engine() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join(DATABASE_FILE)).unwrap();
        assert_eq!(engine.clock_bound().skew_ms, 300_000, "premise: the default");
        let storage = crate::config::StorageConfig { max_clock_skew_secs: 7, ..Default::default() };
        super::apply_clock_bound(&engine, &storage);
        assert_eq!(engine.clock_bound().skew_ms, 7_000, "the configured value reached the engine");
    }

    /// A member of 1 GiB opens its store with less to hold for the database file than one with much memory (ADR-334).
    #[test]
    fn the_store_of_a_small_member_holds_less_for_its_file() {
        for (gib, held) in [(1, 128 << 20), (2, 256 << 20), (64, 256 << 20)] {
            let dir = tempfile::tempdir().unwrap();
            let memory =
                crate::aggmem::Memory { bytes: gib << 30, origin: crate::aggmem::Origin::Ram };
            let options = super::store_options(8 << 20, &memory);
            let engine = Engine::open_with(&dir.path().join(DATABASE_FILE), &options).unwrap();
            assert_eq!(engine.may_hold_for_the_file(), held, "with {gib} GiB");
        }
    }

    /// E43: a write of "this epoch has met a peer" that fails is made again. Left unwritten, the
    /// next start reads the epoch as one that has met nobody, and guards it again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_record_of_the_first_meeting_that_fails_is_written_again() {
        use kimmy_storage::FailPoint;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATABASE_FILE);
        let reads_as_met = || Engine::open(&path).unwrap().has_met_a_peer();
        assert!(!reads_as_met(), "premise: nothing is recorded before the recorder runs");

        let engine = std::sync::Arc::new(Engine::open(&path).unwrap());
        engine.note_met_a_peer();
        engine.fail_next_for_test(FailPoint::MetPeerWrite, 1);
        let recorder =
            super::record_met_a_peer(Arc::clone(&engine), std::time::Duration::from_millis(10));
        tokio::time::timeout(std::time::Duration::from_secs(30), recorder)
            .await
            .expect("the recorder ends");
        drop(engine);
        assert!(reads_as_met(), "the record is made although its first write failed");
    }

    /// Row 31, the daemon's half: its own sinks, driven against a real catching-up state. While
    /// the marker cannot be written the pass cannot be recorded: membership has started and been
    /// offered the addresses, and the hold stays on and the gate shut. Once it can be, the state
    /// has the marker and the names, and only then is the gate open.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pass_opens_nothing_until_the_marker_and_the_names_are_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(&dir.path().join(DATABASE_FILE)).unwrap());
        let wait = std::time::Duration::from_secs(120);
        let catch_up = kimmy_cluster::catchup::CatchUp::open(dir.path(), wait);
        catch_up.hold_for_guard();
        // A directory where the marker's file goes, so that no write of it can succeed.
        let in_the_way = dir.path().join(kimmy_cluster::catchup::FILE);
        std::fs::create_dir(&in_the_way).unwrap();
        let (join, joined) = tokio::sync::watch::channel(false);
        let (offer, mut offered) = tokio::sync::mpsc::channel(4);
        let (gate, opened) = tokio::sync::watch::channel(None);
        let hold = std::sync::Arc::clone(&catch_up);
        let to_let_in = super::LetIn { engine, hold, join, offer, gate };
        let address = std::net::SocketAddr::from(([127, 0, 0, 1], 7001));
        let names = std::collections::BTreeSet::from([kimmy_core::NodeId::from_bytes([3; 16])]);
        let at_pass = kimmy_cluster::guard_rounds::AtPass { names: names.clone(), alone: false };
        let passing = tokio::spawn(to_let_in.pass(vec![address], at_pass));
        assert_eq!(offered.recv().await, Some(address), "membership is offered it first");
        assert!(*joined.borrow(), "and has started");
        tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
        assert_eq!(*opened.borrow(), None, "the gate is shut while nothing can be recorded");
        assert!(catch_up.held_by_guard(), "and the hold is on");
        std::fs::remove_dir(&in_the_way).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), passing)
            .await
            .expect("the pass ends")
            .unwrap();
        assert_eq!(*opened.borrow(), Some(true));
        assert!(!catch_up.held_by_guard());
        assert_eq!(catch_up.reason(), Some(kimmy_cluster::CatchUpReason::Restored));
        assert!(in_the_way.is_file(), "the marker is written");
        assert_eq!(catch_up.awaited_members(), names);
    }

    /// M4 and P7: the start drops the marker where its plan says so and, where this member has a
    /// membership, only for an epoch that has met no peer and that no guard has to decide: a
    /// restore's is decided at its pass, and one that has met a peer is not alone by its own
    /// record.
    #[test]
    fn the_start_discards_a_marker_only_where_nothing_else_decides_it() {
        let alone = super::start_plan(true, false, true);
        let beside = super::start_plan(true, true, true);
        let off = super::start_plan(false, false, true);
        for (plan, membership, met, guarded, discards) in [
            (&alone, true, false, false, true),
            (&alone, true, false, true, false),
            (&alone, true, true, false, false),
            (&alone, false, true, false, true),
            (&alone, false, false, true, true),
            (&off, false, true, false, true),
            (&beside, true, false, false, false),
            (&beside, false, false, true, false),
        ] {
            assert_eq!(
                super::start_discards(plan, membership, met, guarded),
                discards,
                "{plan:?}, membership {membership}, met {met}, guarded {guarded}"
            );
        }
    }

    /// What the guard's rounds are told of the seeds: a source that does not resolve leaves them
    /// incomplete, since what it names is not known.
    #[tokio::test]
    async fn a_seed_source_that_does_not_resolve_leaves_the_seeds_incomplete() {
        let address = std::net::SocketAddr::from(([127, 0, 0, 1], 7001));
        let listed = kimmy_cluster::SeedSource::Static(vec![address]);
        let all = super::seed_addresses(std::slice::from_ref(&listed)).await;
        assert!(all.every_source_resolved, "a list resolves");
        assert_eq!(all.addresses, [address]);
        let unknown: kimmy_cluster::SeedSource = "dns:nobody.invalid".parse().unwrap();
        let some = super::seed_addresses(&[listed, unknown]).await;
        assert_eq!(some.addresses, [address]);
        assert!(!some.every_source_resolved, "a name that does not resolve");
    }

    /// Row 51: the retention collector of a member its guard holds removes nothing, and its first
    /// pass after the hold is let go is a whole interval away (ADR-274). A pass can remove what a
    /// restore still owes its webhooks, from a position as old as its backup.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_held_members_collector_removes_nothing_until_an_interval_after_the_release() {
        use std::time::{Duration, Instant};
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(&dir.path().join(DATABASE_FILE)).unwrap());
        let orders = engine.create_collection("shop", "orders").unwrap();
        for id in 0..3 {
            engine.insert(&orders, bson::doc! { "_id": id }).unwrap();
        }
        let entries = || engine.oplog_entries().unwrap();
        let written = entries();
        assert!(written > 1, "premise: a pass would have something to remove");
        // Past a retention of a second, so that any pass removes all but the newest.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let catch_up = kimmy_cluster::catchup::CatchUp::open(dir.path(), Duration::from_secs(120));
        catch_up.hold_for_guard();
        let mut config = crate::config::Config::default();
        config.storage.gc_interval_secs = 2;
        config.storage.oplog_retention_secs = 1;
        let collector = super::spawn_collector(
            std::sync::Arc::clone(&engine),
            &config,
            kimmy_task::Shutdown::new(),
            std::sync::Arc::clone(&catch_up),
        )
        .expect("a collector");
        // Two intervals and a quarter, so that a schedule which went on ticking while it passed
        // over the held ones would fire three quarters of an interval after the release.
        tokio::time::sleep(Duration::from_millis(4_500)).await;
        assert_eq!(entries(), written, "nothing is removed while the member is held");
        catch_up.release_guard_hold();
        let released = Instant::now();
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert_eq!(entries(), written, "nothing in the half interval after the release");
        while entries() == written {
            assert!(released.elapsed() < Duration::from_secs(10), "no pass after the release");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let after = released.elapsed();
        assert!(
            after >= Duration::from_millis(1_900),
            "removed {after:?} after the release, inside an interval of 2 s"
        );
        collector.abort();
    }

    /// Reopening a store holding a persisted unbound stage populates `unbound_stages_summary().total_bytes`
    /// promptly via the one-time background startup pass without blocking `Engine::open` or waiting for
    /// `storage.gc_interval_secs` (including when retention collection is disabled).
    #[tokio::test(flavor = "multi_thread")]
    async fn startup_measures_persisted_unbound_stage_bytes_without_waiting_for_gc_interval() {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join(DATABASE_FILE);
        let expected_bytes = {
            let engine = Engine::open(&db_path).unwrap();
            engine.create_collection("shop", "orders").unwrap();
            let stage = engine
                .create_stage(
                    "shop",
                    "orders.__stg.startup_bytes",
                    kimmy_core::MergePolicy::Document,
                    kimmy_core::Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0),
                )
                .unwrap();
            engine
                .insert(&stage, bson::doc! { "_id": "d1", "payload": "persisted stage doc" })
                .unwrap();
            engine
                .insert(&stage, bson::doc! { "_id": "d2", "payload": "second stage doc" })
                .unwrap();
            engine.measure_unbound_stages().unwrap();
            let bytes = engine.unbound_stages_summary().total_bytes;
            assert!(bytes > 0, "premise: persisted stage holds measurable DOCS bytes");
            bytes
        };

        // Reopen with a long retention interval (1 hour): `Engine::open` does not read DOCS synchronously,
        // and the startup background task fills `total_bytes` promptly without waiting for GC.
        for gc_interval_secs in [3_600u64, 0u64] {
            let engine = std::sync::Arc::new(Engine::open(&db_path).unwrap());
            assert_eq!(engine.unbound_stages_summary().count, 1, "open measured membership");
            assert_eq!(
                engine.unbound_stages_summary().total_bytes,
                0,
                "open itself does not walk stage DOCS synchronously"
            );

            let catch_up =
                kimmy_cluster::catchup::CatchUp::open(dir.path(), Duration::from_secs(120));
            let mut config = crate::config::Config::default();
            config.storage.gc_interval_secs = gc_interval_secs;
            let shutdown = kimmy_task::Shutdown::new();
            let collector = super::spawn_collector(
                std::sync::Arc::clone(&engine),
                &config,
                shutdown.clone(),
                catch_up,
            )
            .expect("collector runs startup unbound-stage byte measurement");

            let deadline = Instant::now() + Duration::from_secs(5);
            while engine.unbound_stages_summary().total_bytes == 0 {
                assert!(
                    Instant::now() < deadline,
                    "startup background pass did not populate unbound_stage_bytes (gc_interval_secs={gc_interval_secs})"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                engine.unbound_stages_summary().total_bytes,
                expected_bytes,
                "startup background pass measured exact persisted bytes (gc_interval_secs={gc_interval_secs})"
            );

            shutdown.begin();
            engine.stop_walks();
            let _ = tokio::time::timeout(Duration::from_secs(2), collector).await;
        }

        // Stop-token check: `measure_unbound_stage_bytes` honours `WalkScope::Background`.
        let engine = Engine::open(&db_path).unwrap();
        engine.stop_walks();
        assert!(
            matches!(
                engine.measure_unbound_stage_bytes(kimmy_storage::WalkScope::Background),
                Err(kimmy_storage::StorageError::Stopping(_))
            ),
            "startup byte measurement must stop immediately when walks are stopped"
        );
    }

    /// The guard's hold is taken where the guarded decision is made: before the catch-up state is
    /// handed to the API and before any task that does owner work is spawned. Taken later, by the
    /// guard's own task, it would race the webhook dispatcher's first pass, which delivered 7 ms
    /// after the dispatcher started on the run that found owner work unheld. A source check: no run
    /// of a daemon can pin an order that only a race would show.
    #[test]
    fn the_guards_hold_is_taken_before_anything_that_reads_it_is_spawned() {
        let source = include_str!("node.rs");
        let production = &source[..source.find("#[cfg(test)]\nmod tests").expect("the tests")];
        let taken: Vec<_> = production.match_indices(".hold_for_guard()").collect();
        assert_eq!(taken.len(), 1, "the hold is taken, in one place");
        let start = production.find("async fn start_and_serve(").expect("the start");
        let end = start + production[start..].find("\n}\n").expect("its end");
        let hold = taken[0].0;
        assert!(start < hold && hold < end, "where the node starts, not in a task of its own");
        for later in [
            "state.set_catch_up(",
            "let cluster = spawn_cluster(",
            "spawn_collector(Arc::clone(&engine)",
            "supervise(\"webhook_dispatcher\"",
            "Some(spawn_expiry(",
            "supervise(\"embedding_worker\"",
            "supervise(\"summary_worker\"",
        ] {
            let at = production.find(later).expect(later);
            assert!(hold < at, "the hold is taken before `{later}`");
        }
    }

    /// The guard's rounds know their own answers by their token and by no address (ADR-274), so
    /// the daemon gives them every address the seeds resolve to and filters none: a filter of the
    /// addresses this host calls its own would leave a running original at one of them unasked. A
    /// source check: on one host no run can put the original at an address a restore calls its
    /// own, which is only ever the address it binds.
    #[test]
    fn the_guard_asks_every_resolved_seed_and_filters_no_address() {
        let source = include_str!("node.rs");
        let production = &source[..source.find("#[cfg(test)]\nmod tests").expect("the tests")];
        let body = |name: &str| {
            let from = production.find(name).expect(name);
            let length = production[from..].find("\n}\n").expect("its end");
            production[from..from + length]
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let (guard, seeds) = (body("fn spawn_guard("), body("async fn seed_addresses("));
        for (name, code) in [("spawn_guard", &guard), ("seed_addresses", &seeds)] {
            for forbidden in ["advertised(", "own_address", ".filter(", ".retain("] {
                assert!(!code.contains(forbidden), "{name} has `{forbidden}`:\n{code}");
            }
        }
        for needed in ["ask_until_decided(", "seed_addresses("] {
            assert!(guard.contains(needed), "spawn_guard asks the rounds the seeds: {needed}");
        }
    }

    /// The bound is set before the cluster can apply a remote entry: right after the open, and
    /// before `spawn_cluster` starts the replication listener and the sync loop. A source check, as
    /// the open's is: a real start cannot be stopped between the two.
    #[test]
    fn the_clock_bound_is_set_before_the_cluster_is_spawned() {
        let source = include_str!("node.rs");
        let production = &source[..source.find("#[cfg(test)]\nmod tests").expect("the tests")];
        let open = production.find("Engine::open_with(&path, &options)").expect("the open");
        let spawn = production.find("let cluster = spawn_cluster(").expect("the spawn");
        // The HTTP app that reaches the engine (a client's create among it) is installed on the front only
        // after the engine is configured: until then the front refuses.
        let install = production.find("front.install(app);").expect("the install");
        for call in [
            "apply_clock_bound(&engine, &config.storage);",
            "apply_purge_deferral(&engine, &config.server);",
            "apply_join_retention(&engine, &config.storage);",
        ] {
            let set = production.find(call).expect(call);
            assert!(
                open < set && set < spawn && set < install,
                "{call}: open {open} < set {set} < spawn {spawn} and install {install}"
            );
        }
    }

    /// The other members can learn that this store was rewound as soon as they can ask it anything: the start writes it
    /// before `spawn_cluster`, and after a halted host has left the ordinary start, whose store refuses every write. A
    /// source check, as the clock bound's is: a real start cannot be stopped between the two.
    #[test]
    fn the_start_writes_the_rewind_before_the_cluster_is_spawned() {
        let source = include_str!("node.rs");
        let production = &source[..source.find("#[cfg(test)]\nmod tests").expect("the tests")];
        let halted =
            production.find("if let Some(halt) = engine.halted() {").expect("the halted start");
        let spawn = production.find("let cluster = spawn_cluster(").expect("the spawn");
        let write = production
            .find("write_the_rewind(&state)")
            .expect("CLAIM (the start, written): the start writes the rewind");
        assert!(
            halted < write && write < spawn,
            "CLAIM (the start, in its place): halted {halted} < written {write} < spawn {spawn}"
        );
    }

    /// The default join retention `R` a field collection created here takes comes from the tombstone retention
    /// in the configuration, not from the engine's default.
    #[test]
    fn the_configured_join_retention_reaches_the_engine() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join(DATABASE_FILE)).unwrap();
        let storage =
            crate::config::StorageConfig { tombstone_retention_secs: 7_200, ..Default::default() };
        super::apply_join_retention(&engine, &storage);
        assert_eq!(
            engine.default_join_retention_ms(),
            7_200_000,
            "the configured tombstone retention reached the engine's default join retention"
        );
    }

    /// The loss limits a `field` collection created here takes come from the configuration, and a collection carries them
    /// from then on: a collection created before the setting changes keeps what it was created with.
    #[test]
    fn the_configured_loss_limits_reach_the_engine_and_a_collection_keeps_the_ones_it_was_created_with()
     {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join(DATABASE_FILE)).unwrap();
        let first = engine
            .create_collection_with_policy("shop", "before", kimmy_core::MergePolicy::Field, None)
            .unwrap();
        assert_eq!(
            first.loss_limits,
            Some(kimmy_core::LossLimits { cap: 4, cut_bytes: 64 }),
            "the default"
        );
        let storage = crate::config::StorageConfig {
            loss_records_per_document: 12,
            loss_value_cut_bytes: 500,
            ..Default::default()
        };
        super::apply_join_retention(&engine, &storage);
        let second = engine
            .create_collection_with_policy("shop", "after", kimmy_core::MergePolicy::Field, None)
            .unwrap();
        assert_eq!(second.loss_limits, Some(kimmy_core::LossLimits { cap: 12, cut_bytes: 500 }));
        assert_eq!(
            engine.get_collection("shop", "before").unwrap().loss_limits,
            Some(kimmy_core::LossLimits { cap: 4, cut_bytes: 64 }),
            "the one created before keeps its own"
        );
        let document = engine
            .create_collection_with_policy("shop", "plain", kimmy_core::MergePolicy::Document, None)
            .unwrap();
        assert_eq!(document.loss_limits, None, "a document collection has none");
    }

    /// The open that returns says the rebuild completed, so an exit of this
    /// run before `settle` stops passing the decision to force on (the marker
    /// an exit writes is a function of whether the rebuild completed, B3 review
    /// A F1). A source check: a real start cannot be stopped between the open
    /// and `settle`, where the difference shows.
    #[test]
    fn the_open_that_returns_says_the_rebuild_completed() {
        let source = include_str!("node.rs");
        let open = source.find("Engine::open_with(&path, &options)").expect("the open");
        let arm = &source[open..open + 400];
        assert!(arm.contains("Ok(engine) => {"), "{arm}");
        assert!(
            arm.contains("lifecycle::rebuilt(&config.storage.data_dir);"),
            "the open's Ok arm must call lifecycle::rebuilt: {arm}"
        );
    }

    /// **The stop freezes the yield evaluator first** (ADR-213, B9): at the stop's
    /// first signal, before `shutdown` is announced to the supervised tasks. A task
    /// that wakes on the announcement therefore always finds the evaluator frozen,
    /// so the probe's own end is never read as "no wake". Asked many times, because
    /// the wrong order loses a race and not every one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_stop_freezes_the_evaluator_before_it_announces_to_the_tasks() {
        use kimmy_cluster::yielding::Published;
        use kimmy_cluster::yielding::driver::{EvaluatorHandle, ManualClock};
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join(DATABASE_FILE)).unwrap());
        for round in 0..300 {
            let shutdown = kimmy_task::Shutdown::new();
            let handle =
                EvaluatorHandle::new(Arc::new(ManualClock::new()), Arc::new(Published::default()));
            let stop = Stop {
                shutdown: shutdown.clone(),
                engine: Arc::clone(&engine),
                by: Arc::default(),
                evaluator: Arc::default(),
                stopping: Arc::default(),
            };
            let _ = stop.evaluator.set(handle.clone());
            // An OS thread spinning on the announcement reads the freeze the
            // instant the announcement is visible, with no scheduler between.
            let spinner = std::thread::spawn({
                let (shutdown, handle) = (shutdown.clone(), handle.clone());
                move || {
                    while !shutdown.has_begun() {
                        std::hint::spin_loop();
                    }
                    handle.is_frozen()
                }
            });
            let woken = tokio::spawn({
                let (shutdown, handle) = (shutdown.clone(), handle.clone());
                async move {
                    shutdown.wait_begun().await;
                    handle.is_frozen()
                }
            });
            tokio::task::yield_now().await;
            stop.begin();
            assert!(
                woken.await.unwrap(),
                "round {round}: a task woke on the stop's announcement and found the evaluator not \
                 yet frozen"
            );
            assert!(
                spinner.join().unwrap(),
                "round {round}: a thread watching the announcement saw it before the freeze"
            );
            assert!(stop.stopping.load(std::sync::atomic::Ordering::SeqCst));
        }
    }

    /// A stop that began before the evaluator was installed
    /// freezes it as it is installed, and one that begins after freezes it as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_evaluator_installed_after_the_stop_began_is_frozen_at_once() {
        use kimmy_cluster::yielding::Published;
        use kimmy_cluster::yielding::driver::{EvaluatorHandle, ManualClock};
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join(DATABASE_FILE)).unwrap());
        let new_handle =
            || EvaluatorHandle::new(Arc::new(ManualClock::new()), Arc::new(Published::default()));
        let stop = |engine: &Arc<Engine>| Stop {
            shutdown: kimmy_task::Shutdown::new(),
            engine: Arc::clone(engine),
            by: Arc::default(),
            evaluator: Arc::default(),
            stopping: Arc::default(),
        };
        // The stop first, the install after.
        let early = stop(&engine);
        early.begin();
        let handle = new_handle();
        early.attach_evaluator(handle.clone());
        assert!(handle.is_frozen(), "installed into a stop that had begun");
        // The control: the install first, the stop after.
        let late = stop(&engine);
        let handle = new_handle();
        late.attach_evaluator(handle.clone());
        assert!(!handle.is_frozen(), "installed before any stop: still running");
        late.begin();
        assert!(handle.is_frozen());
    }

    /// A start that failed before it opened the store, and holds no lock on
    /// the directory, cannot know the directory is its own: it puts back the
    /// marker it set aside and writes none. With the lock held it records the
    /// failed start as before.
    #[test]
    fn a_failure_before_the_open_without_the_directory_lock_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let marker = data.join("kimmy.last-exit");
        std::fs::write(&marker, "exit = \"shutdown\"\n").unwrap();
        let database = data.join(DATABASE_FILE);
        let failed = || anyhow::anyhow!("binding: in use").context(BeforeOpen);

        let _ = lifecycle::previous_run(data, &database);
        assert!(!marker.exists(), "the start sets the marker aside");
        let _ = record_outcome(data, Err(failed()), Ok(()), false);
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "exit = \"shutdown\"\n");
        assert!(!data.join("kimmy.last-exit.previous").exists());

        let _ = lifecycle::previous_run(data, &database);
        let _ = record_outcome(data, Err(failed()), Ok(()), true);
        assert!(
            std::fs::read_to_string(&marker).unwrap().contains("exit = \"error\""),
            "with the lock the failed start is recorded"
        );
    }

    /// The watcher says a phase once per 30 s, not before the first 30 s, and
    /// says it again for a new phase.
    #[test]
    fn a_long_phase_is_said_once_per_thirty_seconds() {
        use kimmy_storage::{OpenPhase, OpenSnapshot};
        let at = |phase, secs| OpenSnapshot {
            phase,
            phase_age: Duration::from_secs(secs),
            done: 0,
            total: 0,
        };
        let mut watch = OpenWatch { last: None };
        assert!(!watch.due(&at(OpenPhase::Verifying, 29)));
        assert!(watch.due(&at(OpenPhase::Verifying, 30)));
        assert!(!watch.due(&at(OpenPhase::Verifying, 45)));
        assert!(watch.due(&at(OpenPhase::Verifying, 61)));
        assert!(!watch.due(&at(OpenPhase::Counting, 3)));
        assert!(watch.due(&at(OpenPhase::Counting, 31)));
    }
    use std::net::SocketAddr;

    use axum::extract::ConnectInfo;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    /// The daemon's confirmer over one member that accepts a connection and
    /// never answers, with its own deadline of ten seconds; and a schema
    /// change's entry to hand it.
    async fn silent_member() -> (
        kimmy_api::DdlConfirmer,
        kimmy_core::OplogEntry,
        tokio::task::JoinHandle<()>,
        tempfile::TempDir,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let silent = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.create_collection("shop", "orders").unwrap();
        engine
            .create_index(
                "shop",
                "orders",
                vec![kimmy_storage::IndexField::ascending("email")],
                false,
                Some("by_email".into()),
            )
            .unwrap();
        let entry = engine
            .entries_for_peer(kimmy_core::Hlc::ZERO, 1_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
            .pop()
            .unwrap();
        let members = kimmy_cluster::Members::default();
        members.insert_for_test(addr, kimmy_core::NodeId::generate());
        let confirmer = kimmy_cluster::Confirmer::new(
            engine,
            "a-secret-long-enough-for-the-node-tests".into(),
            members.clone(),
            kimmy_cluster::ConfirmConfig::new(Duration::from_secs(30)),
        );
        let (_, open) = tokio::sync::watch::channel(Some(true));
        (ddl_confirmer(confirmer, members, Duration::from_secs(10), open), entry, silent, dir)
    }

    /// A member that counts the connections made to it, and a confirmer whose gate (the
    /// mistaken-restore guard's) says `verdict`: `None` while the guard waits, `Some(false)` once
    /// it halted the host, `Some(true)` once it passed.
    async fn counted_member(
        verdict: Option<bool>,
    ) -> (
        kimmy_api::DdlConfirmer,
        kimmy_core::OplogEntry,
        Arc<std::sync::atomic::AtomicUsize>,
        tokio::task::JoinHandle<()>,
        tempfile::TempDir,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&connections);
        let silent = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                held.push(socket);
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.create_collection("shop", "orders").unwrap();
        engine
            .create_index(
                "shop",
                "orders",
                vec![kimmy_storage::IndexField::ascending("email")],
                false,
                Some("by_email".into()),
            )
            .unwrap();
        let entry = engine
            .entries_for_peer(kimmy_core::Hlc::ZERO, 1_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
            .pop()
            .unwrap();
        let members = kimmy_cluster::Members::default();
        members.insert_for_test(addr, kimmy_core::NodeId::generate());
        let confirmer = kimmy_cluster::Confirmer::new(
            engine,
            "a-secret-long-enough-for-the-node-tests".into(),
            members.clone(),
            kimmy_cluster::ConfirmConfig::new(Duration::from_secs(30)),
        );
        let (_, gate) = tokio::sync::watch::channel(verdict);
        let confirm = ddl_confirmer(confirmer, members, Duration::from_secs(10), gate);
        (confirm, entry, connections, silent, dir)
    }

    /// The guard exists to stop a fresh epoch from reaching peers before it passes, and the
    /// schema-change confirmation reaches peers: while the guard waits, or after it halted the
    /// host, a confirmation answers at once with every member pending, naming why, and makes no
    /// connection. Once the guard passed it dials as it always did.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_confirmer_reaches_no_peer_until_the_guard_has_passed() {
        use futures::FutureExt;
        for verdict in [None, Some(false)] {
            let (confirm, entry, connections, silent, _dir) = counted_member(verdict).await;
            let found = confirm(entry, None)
                .now_or_never()
                .unwrap_or_else(|| panic!("{verdict:?}: answered at once, awaiting nothing"));
            assert_eq!(found.pending.len(), 1, "{verdict:?}: {found:?}");
            assert_eq!(found.pending[0].1, super::GUARD_NOT_PASSED, "{verdict:?}");
            tokio::time::sleep(Duration::from_millis(300)).await;
            let dialled = connections.load(std::sync::atomic::Ordering::SeqCst);
            assert_eq!(dialled, 0, "{verdict:?}: no dial");
            silent.abort();
        }
        let (confirm, entry, connections, silent, _dir) = counted_member(Some(true)).await;
        let _ = tokio::time::timeout(Duration::from_millis(500), confirm(entry, None)).await;
        assert!(connections.load(std::sync::atomic::Ordering::SeqCst) >= 1, "a passed guard dials");
        silent.abort();
    }

    /// The request's time left caps the confirmer's own deadline: a member
    /// that never answers is pending once the request's time is up, not after
    /// the confirmer's ten seconds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_daemons_confirmer_waits_no_longer_than_the_request_has_left() {
        let (confirm, entry, silent, _dir) = silent_member().await;
        let started = std::time::Instant::now();
        let found = tokio::time::timeout(
            Duration::from_secs(5),
            confirm(entry, Some(Duration::from_millis(300))),
        )
        .await
        .expect("capped by the request's time, not the confirmer's ten seconds");
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert_eq!(found.pending.len(), 1, "{found:?}");
        assert_eq!(found.pending[0].1, "no answer within 300ms");
        silent.abort();
    }

    /// Given no time at all, the daemon's confirmer is ready when first
    /// polled, with the member pending: the caller never awaits it, so a
    /// committed change is answered before an overdue deadline can fire.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_daemons_confirmer_given_no_time_answers_at_once() {
        use futures::FutureExt;
        let (confirm, entry, silent, _dir) = silent_member().await;
        let found = confirm(entry, Some(Duration::ZERO))
            .now_or_never()
            .expect("ready when first polled, with nothing awaited");
        assert_eq!(found.pending.len(), 1, "{found:?}");
        assert_eq!(found.pending[0].1, "the request's deadline left no time to wait for an answer");
        silent.abort();
    }

    /// Each way a confirmation ends, sorted as the response reports it: a
    /// member still purging a drop of this name (ADR-189), or one backing off
    /// after a push it did not answer (ADR-191), is pending, carried by
    /// anti-entropy, and not a refusal.
    #[test]
    fn a_confirmation_is_sorted_into_confirmed_refused_or_pending() {
        use kimmy_cluster::{ConfirmOutcome, Resolution};
        let addr: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
        let node = kimmy_core::NodeId::from_bytes([1; 16]);
        let pending =
            |outcome, reason: &str| Resolution::Pending { outcome, reason: reason.to_string() };
        assert_eq!(classify(addr, node, Resolution::Confirmed), Pushed::Confirmed);
        assert_eq!(classify(addr, node, Resolution::Refused), Pushed::Refused);
        for outcome in ConfirmOutcome::ALL {
            if matches!(outcome, ConfirmOutcome::Confirmed | ConfirmOutcome::Refused) {
                continue;
            }
            assert_eq!(
                classify(addr, node, pending(outcome, "why")),
                Pushed::Pending("why".to_string()),
                "{outcome:?}"
            );
        }
    }

    #[test]
    fn the_node_records_a_pushed_window_once_and_a_pulled_round_only_as_pulled() {
        // The two hooks the node installs, held to what each records. The
        // push hook counts a window's applies under `via="push"` once, beside
        // what it refused and declined; the round hook counts the pulls'
        // applies under `via="pull"` and nothing under `via="push"`.
        let metrics = Arc::new(kimmy_api::Metrics::default());
        let pushed = pushed_hook(Arc::clone(&metrics), |m| m);
        pushed(&kimmy_storage::SyncOutcome {
            ddl: 2,
            ddl_refused: 1,
            ddl_declined: 1,
            ..Default::default()
        });
        let s = metrics.snapshot();
        assert_eq!(
            (
                s.sync_ddl_applied_push,
                s.sync_ddl_applied_pull,
                s.sync_ddl_refused,
                s.sync_ddl_declined
            ),
            (2, 0, 1, 1)
        );

        let round = round_hook(Arc::clone(&metrics), |m| m);
        round(kimmy_cluster::RoundReport { ddl_applied: 3, ..Default::default() });
        let s = metrics.snapshot();
        assert_eq!((s.sync_ddl_applied_pull, s.sync_ddl_applied_push), (3, 2));
    }

    #[test]
    fn the_node_records_a_failed_serve_under_its_reason_and_no_other() {
        let metrics = Arc::new(kimmy_api::Metrics::default());
        let failed = serve_failed_hook(Arc::clone(&metrics), |m| m);
        failed(kimmy_cluster::ServeFailure::Io);
        failed(kimmy_cluster::ServeFailure::Io);
        failed(kimmy_cluster::ServeFailure::Unauthenticated);
        let s = metrics.snapshot();
        for reason in kimmy_cluster::ServeFailure::ALL {
            let expected = match reason {
                kimmy_cluster::ServeFailure::Io => 2,
                kimmy_cluster::ServeFailure::Unauthenticated => 1,
                _ => 0,
            };
            assert_eq!(s.sync_serve_failures[reason.slot()], expected, "{reason:?}");
        }
    }

    #[test]
    fn node_identity_is_stable_across_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATABASE_FILE);

        let first = Engine::open(&path).unwrap().node_id();
        let second = Engine::open(&path).unwrap().node_id();
        assert_eq!(first, second, "identity must survive a restart");
    }

    #[test]
    fn auth_on_with_no_secret_refuses_rather_than_signing_with_the_constant() {
        // The second half of the defence. `Config::validate` refuses this
        // combination at the CLI; this is the line where the constant would
        // otherwise become a signing key, and a forged token follows from that.
        let mut auth = AuthConfig {
            root_password: Some("hunter2".into()),
            jwt_secret: None,
            insecure_no_auth: false,
            ..Default::default()
        };

        let err = signing_key(&auth).unwrap_err().to_string();
        assert!(err.contains("jwt_secret"), "unhelpful error: {err}");

        // With auth off the throwaway key is correct: nothing verifies a token.
        auth.insecure_no_auth = true;
        assert_eq!(signing_key(&auth).unwrap(), THROWAWAY_SIGNING_KEY);

        // A configured secret always wins, so the throwaway can never displace
        // an operator's key.
        auth.jwt_secret = Some("a-signing-key-of-adequate-length".into());
        assert_eq!(signing_key(&auth).unwrap(), "a-signing-key-of-adequate-length");
        auth.insecure_no_auth = false;
        assert_eq!(signing_key(&auth).unwrap(), "a-signing-key-of-adequate-length");
    }

    #[test]
    fn the_throwaway_key_satisfies_the_token_issuer() {
        // It is only ever used with auth off, but `TokenIssuer::new` rejects a
        // short secret — so shortening this constant would stop an auth-off
        // node from starting at all.
        TokenIssuer::new(THROWAWAY_SIGNING_KEY, 3600).expect("throwaway key must be accepted");
    }

    /// A self-signed certificate for `localhost`, written to a temp directory.
    ///
    /// Generated per run rather than checked in: a private key in the
    /// repository trips secret scanners and eventually expires, and neither
    /// problem is worth inheriting for a fixture this cheap to build.
    fn self_signed() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf, Vec<u8>) {
        let issued = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("server.crt");
        let key_path = dir.path().join("server.key");
        std::fs::write(&cert_path, issued.cert.pem()).unwrap();
        std::fs::write(&key_path, issued.signing_key.serialize_pem()).unwrap();
        let der = issued.cert.der().to_vec();
        (dir, cert_path, key_path, der)
    }

    /// Another self-signed certificate for `localhost`, written over the paths
    /// an existing one occupies.
    ///
    /// A *different* certificate, deliberately: the only way to prove a reload
    /// swapped anything is a client that trusts the new one and not the old.
    fn overwrite_with_a_new_cert(
        cert_path: &std::path::Path,
        key_path: &std::path::Path,
    ) -> Vec<u8> {
        let issued = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        std::fs::write(cert_path, issued.cert.pem()).unwrap();
        std::fs::write(key_path, issued.signing_key.serialize_pem()).unwrap();
        issued.cert.der().to_vec()
    }

    /// Whether a handshake against `addr` succeeds while trusting only `der`.
    async fn handshake_trusting(addr: SocketAddr, der: Vec<u8>) -> bool {
        let Ok(stream) = tokio::net::TcpStream::connect(addr).await else {
            return false;
        };
        let name =
            tokio_rustls::rustls::pki_types::ServerName::try_from("localhost").unwrap().to_owned();
        client_config(der).connect(name, stream).await.is_ok()
    }

    #[tokio::test]
    async fn a_reload_swaps_the_certificate_the_next_handshake_gets() {
        kimmy_cluster::tls::install_provider();
        let (_dir, cert, key, first_der) = self_signed();

        let tls = RustlsConfig::from_pem_file(&cert, &key).await.unwrap();
        let addr = serve_echoing_peer(Some(tls.clone())).await;
        let metrics = kimmy_api::Metrics::default();

        assert!(
            handshake_trusting(addr, first_der.clone()).await,
            "the certificate the server started with must serve"
        );

        let second_der = overwrite_with_a_new_cert(&cert, &key);
        reload(&tls, &cert, &key, &metrics).await;

        assert!(
            handshake_trusting(addr, second_der).await,
            "a new handshake must get the reloaded certificate, with no restart and no rebind"
        );
        assert!(
            !handshake_trusting(addr, first_der).await,
            "and the replaced certificate must be gone, or the reload only appeared to work"
        );
        assert!(
            metrics.render().contains("kimmy_tls_reloads_total{outcome=\"ok\"} 1"),
            "a successful reload is counted"
        );
    }

    #[tokio::test]
    async fn an_unreadable_certificate_leaves_the_one_in_use_serving() {
        // The hazard this whole feature introduces. At startup a bad
        // certificate is fatal because there is nothing to fall back to; at
        // reload there is, and taking the node down instead would turn a
        // botched rotation into an outage. See ADR-039 and ADR-049.
        kimmy_cluster::tls::install_provider();
        let (_dir, cert, key, der) = self_signed();

        let tls = RustlsConfig::from_pem_file(&cert, &key).await.unwrap();
        let addr = serve_echoing_peer(Some(tls.clone())).await;
        let metrics = kimmy_api::Metrics::default();

        std::fs::write(&cert, b"-----BEGIN CERTIFICATE-----\nnot a certificate\n").unwrap();
        reload(&tls, &cert, &key, &metrics).await;

        assert!(
            handshake_trusting(addr, der).await,
            "a node serving a good certificate must keep serving it when a bad one appears"
        );
        assert!(
            metrics.render().contains("kimmy_tls_reloads_total{outcome=\"failed\"} 1"),
            "and the failure must be visible, because its consequence arrives weeks later"
        );
    }

    #[tokio::test]
    async fn a_half_rotated_pair_is_refused_rather_than_half_applied() {
        // Replacing a certificate and its key is two writes, and between them
        // the pair does not match. The window is absorbed, not closed: the
        // mismatch fails to parse and the old pair keeps serving until the
        // next attempt finds both halves.
        kimmy_cluster::tls::install_provider();
        let (_dir, cert, key, der) = self_signed();

        let tls = RustlsConfig::from_pem_file(&cert, &key).await.unwrap();
        let addr = serve_echoing_peer(Some(tls.clone())).await;
        let metrics = kimmy_api::Metrics::default();

        // A new certificate, but still the old key.
        let orphan = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        std::fs::write(&cert, orphan.cert.pem()).unwrap();

        reload(&tls, &cert, &key, &metrics).await;
        assert!(
            handshake_trusting(addr, der).await,
            "a mismatched pair must not be adopted; the previous one keeps serving"
        );

        // Now the key lands, and the pair is whole.
        std::fs::write(&key, orphan.signing_key.serialize_pem()).unwrap();
        reload(&tls, &cert, &key, &metrics).await;
        assert!(
            handshake_trusting(addr, orphan.cert.der().to_vec()).await,
            "once both halves are on disk the retry must succeed"
        );
    }

    #[tokio::test]
    async fn the_poll_notices_a_rewritten_file_and_ignores_an_untouched_one() {
        let (_dir, cert, key, _) = self_signed();

        let before = stamps(&cert, &key).await;
        assert!(before.is_some(), "both files exist, so both stat");
        assert_eq!(before, stamps(&cert, &key).await, "an untouched pair must not look changed");

        // Filesystem timestamps are coarse enough that an immediate rewrite can
        // land in the same tick, so the mtime is set explicitly rather than
        // raced for.
        overwrite_with_a_new_cert(&cert, &key);
        let later = std::time::SystemTime::now() + Duration::from_secs(10);
        std::fs::File::options().write(true).open(&cert).unwrap().set_modified(later).unwrap();

        assert_ne!(before, stamps(&cert, &key).await, "a rewritten certificate must look changed");
    }

    #[test]
    fn a_signal_always_reloads_and_the_timer_only_reloads_on_a_change() {
        let t = |secs: u64| std::time::UNIX_EPOCH + Duration::from_secs(secs);
        let a: Stamps = Some((t(1), t(2)));
        let b: Stamps = Some((t(9), t(2)));

        // The timer: a change, and only a change.
        assert!(should_reload(false, b, a), "a moved mtime must reload");
        assert!(!should_reload(false, a, a), "an unchanged pair must not");
        // A file that vanished mid-rotation reads as changed, not as nothing.
        assert!(should_reload(false, None, a));
        assert!(should_reload(false, a, None));

        // SIGHUP: unconditional. An operator who has just replaced a file is
        // not asking whether it looks different.
        assert!(should_reload(true, a, a), "a signal must reload regardless");
        assert!(should_reload(true, None, None));
    }

    #[tokio::test]
    async fn a_missing_file_reads_as_changed_rather_than_as_an_error() {
        // A rotation can momentarily unlink a file. That must not panic, and it
        // must not read as "unchanged" — the reload that follows is what
        // reports the real problem, if there is one.
        let (_dir, cert, key, _) = self_signed();
        let present = stamps(&cert, &key).await;

        std::fs::remove_file(&cert).unwrap();
        assert_eq!(stamps(&cert, &key).await, None);
        assert_ne!(stamps(&cert, &key).await, present);
    }

    /// A run's end as `run` hands it to `conclude`: the engine closed to
    /// writes within `cap`, the stop begun now.
    fn ended(dir: &std::path::Path, engine: Arc<Engine>, cap: Duration) -> RunEnd {
        let outcome = close_for_exit(&engine, cap);
        RunEnd {
            writes_open: outcome.is_err(),
            outcome,
            engine: Some(engine),
            held: None,
            data_dir: dir.to_path_buf(),
            stop_by: Some(std::time::Instant::now()),
            test_stop: None,
            opened: true,
        }
    }

    /// A start that failed with no engine handed back, `opened` saying
    /// whether it had opened the store.
    fn failed_start(dir: &std::path::Path, opened: bool) -> RunEnd {
        RunEnd {
            outcome: Err(anyhow::anyhow!("a failure after the open, on purpose")),
            engine: None,
            held: None,
            data_dir: dir.to_path_buf(),
            stop_by: Some(std::time::Instant::now()),
            writes_open: false,
            test_stop: None,
            opened,
        }
    }

    /// A start that failed after it opened the store, whose engine a thread
    /// still holds when the run concludes, does not leave a marker that says
    /// the store was closed: it says `storage_not_closed`, and `main` exits
    /// 75. The same failure with the store closed, or before the open on a
    /// store the run never opened, is the failed start it was.
    #[test]
    fn a_start_that_failed_after_the_open_with_the_store_still_held_is_not_closed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATABASE_FILE);
        let still_held = Engine::open(&path).unwrap();
        let outcome = conclude_now(failed_start(dir.path(), true));
        assert!(not_closed(&outcome), "{outcome:?}");
        // What `main` prints keeps the start's own error under it.
        let printed = format!("{:#}", outcome.as_ref().unwrap_err());
        assert!(printed.starts_with("exiting without closing the storage engine"), "{printed}");
        assert!(printed.contains("a failure after the open, on purpose"), "{printed}");
        let last = marker(dir.path());
        assert_eq!(last.exit, lifecycle::Exit::StorageNotClosed);
        assert!(last.cause.unwrap().contains("still open when the process stopped"));

        // A start that never opened it records a failed start, held or not:
        // the store's state is not this run's.
        let dir = tempfile::tempdir().unwrap();
        drop(still_held);
        let still_held = Engine::open(&dir.path().join(DATABASE_FILE)).unwrap();
        let outcome = conclude_now(failed_start(dir.path(), false));
        assert!(!not_closed(&outcome), "{outcome:?}");
        assert_eq!(marker(dir.path()).exit, lifecycle::Exit::Error);
        drop(still_held);

        // Opened and closed again: a failed start.
        let outcome = conclude_now(failed_start(dir.path(), true));
        assert!(!not_closed(&outcome), "{outcome:?}");
        assert_eq!(marker(dir.path()).exit, lifecycle::Exit::Error);
    }

    fn conclude_now(end: RunEnd) -> Result<()> {
        conclude(end, tokio::runtime::Builder::new_current_thread().build().unwrap())
    }

    /// The marker this run left, as the next start reads it.
    fn marker(dir: &std::path::Path) -> lifecycle::LastExit {
        match lifecycle::previous_run(dir, &dir.join(DATABASE_FILE)) {
            lifecycle::PreviousRun::Ended(last) => last,
            other => panic!("no readable marker: {other:?}"),
        }
    }

    fn not_closed(outcome: &Result<()>) -> bool {
        outcome.as_ref().is_err_and(|e| e.downcast_ref::<StorageNotClosed>().is_some())
    }

    /// A write in progress at the end of the drain delays the clean-exit
    /// marker until it ends, and one that outlasts the cap means no clean
    /// marker (ADR-192): the marker must never say `shutdown` while a commit
    /// can still land. Past the cap it says `storage_not_closed`, and `main`
    /// exits 75.
    #[test]
    fn the_clean_exit_marker_waits_for_the_write_in_progress_and_is_withheld_past_the_cap() {
        use std::sync::atomic::{AtomicBool, Ordering};

        /// A writer held until `release` is sent (or a safety timeout, so a
        /// product that waited on it fails the test instead of hanging it).
        /// `holding` is true from the moment the writer is taken until just
        /// before it is let go: the order of events is asserted through it,
        /// never how long anything took.
        struct Hold {
            holding: Arc<AtomicBool>,
            release: std::sync::mpsc::Sender<()>,
            thread: std::thread::JoinHandle<()>,
        }
        let hold = |engine: &Arc<Engine>| {
            let (held, is_held) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel::<()>();
            let holding = Arc::new(AtomicBool::new(true));
            let (engine, flag) = (Arc::clone(engine), Arc::clone(&holding));
            let thread = std::thread::spawn(move || {
                let guard = engine.hold_writer(kimmy_storage::WriterHolder::Bulk);
                held.send(()).unwrap();
                let _ = released.recv_timeout(Duration::from_secs(30));
                flag.store(false, Ordering::SeqCst);
                drop(guard);
            });
            is_held.recv().unwrap();
            Hold { holding, release, thread }
        };

        // Past the cap: storage_not_closed, and the conclusion did not wait
        // for the write: it was still in progress when the run ended.
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join(DATABASE_FILE)).unwrap());
        let write = hold(&engine);
        let outcome = conclude_now(ended(dir.path(), engine, Duration::from_millis(200)));
        assert!(write.holding.load(Ordering::SeqCst), "the end waited for the write to finish");
        assert!(not_closed(&outcome), "{outcome:?}");
        let last = marker(dir.path());
        assert_eq!(last.exit, lifecycle::Exit::StorageNotClosed);
        assert!(last.cause.unwrap().contains("a write was still in progress"));
        write.release.send(()).unwrap();
        write.thread.join().unwrap();

        // Inside the cap: the marker waits for the write, and the close. The
        // write is let go only once the close to writes has begun, so it is
        // in progress while the close waits, however slowly this runs.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATABASE_FILE);
        let engine = Arc::new(Engine::open(&path).unwrap());
        let write = hold(&engine);
        let releaser = {
            let engine = Arc::clone(&engine);
            let release = write.release.clone();
            std::thread::spawn(move || {
                while !engine.is_stopping() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                release.send(()).unwrap();
            })
        };
        let end = ended(dir.path(), engine, Duration::from_secs(30));
        assert!(!write.holding.load(Ordering::SeqCst), "the close did not wait");
        conclude_now(end).unwrap();
        assert_eq!(marker(dir.path()).exit, lifecycle::Exit::Shutdown);
        assert!(kimmy_storage::format::closed_cleanly(&path).unwrap());
        releaser.join().unwrap();
        write.thread.join().unwrap();
    }

    /// `exit = "shutdown"` is written only after redb closed: the engine is
    /// dropped by `conclude`, and the header then says the store is clean. A
    /// holder that lets go inside the deadline is waited for.
    #[test]
    fn a_clean_stop_closes_the_store_before_its_marker_and_waits_for_a_late_holder() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATABASE_FILE);
        let engine = Arc::new(Engine::open(&path).unwrap());
        engine.create_collection("db", "c").unwrap();
        let late = Arc::clone(&engine);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(500));
            drop(late);
        });
        conclude_now(ended(dir.path(), engine, Duration::from_secs(1))).unwrap();
        assert!(kimmy_storage::format::closed_cleanly(&path).unwrap());
        assert_eq!(marker(dir.path()).exit, lifecycle::Exit::Shutdown);
    }

    /// A thread still holding the engine when the stop's time runs out, as a
    /// walk serving a peer did (the 0.40.0 finding): no `shutdown` marker, and
    /// the stop is still bounded.
    #[test]
    fn a_holder_past_the_deadline_is_storage_not_closed() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join(DATABASE_FILE)).unwrap());
        let stuck = Arc::clone(&engine);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(30));
            drop(stuck);
        });
        let started = std::time::Instant::now();
        let outcome = conclude_now(ended(dir.path(), engine, Duration::from_secs(1)));
        let took = started.elapsed();
        assert!(took < RUNTIME_SHUTDOWN_FLOOR + Duration::from_secs(3), "{took:?}");
        assert!(not_closed(&outcome), "{outcome:?}");
        let last = marker(dir.path());
        assert_eq!(last.exit, lifecycle::Exit::StorageNotClosed);
        assert!(last.cause.unwrap().contains("still held by a thread"));
    }

    /// A close that is still writing at the deadline is given up, and says that nothing is lost.
    #[test]
    fn a_close_past_the_deadline_is_storage_not_closed() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join(DATABASE_FILE)).unwrap());
        let mut end = ended(dir.path(), engine, Duration::from_secs(1));
        end.test_stop = Some(TestStop::SlowClose(Duration::from_secs(60)));
        let started = std::time::Instant::now();
        let outcome = conclude_now(end);
        let took = started.elapsed();
        assert!(took < 2 * RUNTIME_SHUTDOWN_FLOOR + Duration::from_secs(3), "{took:?}");
        assert!(not_closed(&outcome), "{outcome:?}");
        let last = marker(dir.path());
        assert_eq!(last.exit, lifecycle::Exit::StorageNotClosed);
        assert!(last.cause.unwrap().contains("the next start applies the commit log"));
    }

    /// redb latches a need for repair when a write transaction is dropped
    /// while its thread panics, and a clean close then leaves the header
    /// dirty with no I/O error anywhere: the header is what is read, so the
    /// marker says `storage_not_closed`, never `shutdown`.
    #[test]
    fn a_panic_inside_a_write_is_storage_not_closed_however_clean_the_stop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATABASE_FILE);
        let engine = Arc::new(Engine::open(&path).unwrap());
        let panicking = Arc::clone(&engine);
        assert!(std::thread::spawn(move || panicking.panic_inside_a_write()).join().is_err());
        let outcome = conclude_now(ended(dir.path(), engine, Duration::from_secs(1)));
        assert!(not_closed(&outcome), "{outcome:?}");
        let last = marker(dir.path());
        assert_eq!(last.exit, lifecycle::Exit::StorageNotClosed);
        assert!(last.cause.unwrap().contains("needing recovery"));
        assert!(!kimmy_storage::format::closed_cleanly(&path).unwrap());
    }

    /// Serving that fails ends as an error, not a shutdown, and the engine
    /// is still closed first: the `error` marker comes after a clean close.
    #[test]
    fn serving_that_fails_closes_the_store_and_records_the_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATABASE_FILE);
        let engine = Arc::new(Engine::open(&path).unwrap());
        let mut end = ended(dir.path(), engine, Duration::from_secs(1));
        end.outcome = Err(anyhow::anyhow!("serving failed"));
        let outcome = conclude_now(end);
        assert!(outcome.is_err() && !not_closed(&outcome), "{outcome:?}");
        assert!(kimmy_storage::format::closed_cleanly(&path).unwrap());
        let last = marker(dir.path());
        assert_eq!(last.exit, lifecycle::Exit::Error);
        assert_eq!(last.cause.as_deref(), Some("serving failed"));
    }

    /// A write still open at the cap is not hidden by serving that failed
    /// too: the cause names the write, and the runtime is not waited on.
    #[test]
    fn serving_that_fails_does_not_hide_a_write_left_open() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join(DATABASE_FILE)).unwrap());
        let writer = Arc::clone(&engine);
        let (held, is_held) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let guard = writer.hold_writer(kimmy_storage::WriterHolder::Bulk);
            held.send(()).unwrap();
            std::thread::sleep(Duration::from_secs(5));
            drop(guard);
        });
        is_held.recv().unwrap();
        let mut end = ended(dir.path(), engine, Duration::from_millis(200));
        assert!(end.writes_open);
        end.outcome = Err(anyhow::anyhow!("serving failed"));
        let started = std::time::Instant::now();
        let outcome = conclude_now(end);
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        assert!(not_closed(&outcome), "{outcome:?}");
        let last = marker(dir.path());
        assert_eq!(last.exit, lifecycle::Exit::StorageNotClosed);
        assert!(last.cause.unwrap().contains("a write was still in progress"));
    }

    #[test]
    fn the_stop_test_switch_parses_what_it_documents() {
        assert_eq!(TestStop::parse("hold_engine"), Some(TestStop::HoldEngine));
        assert_eq!(TestStop::parse("panic_in_write"), Some(TestStop::PanicInWrite));
        assert_eq!(TestStop::parse("serve_error"), Some(TestStop::ServeError));
        assert_eq!(TestStop::parse("panic_in_run"), Some(TestStop::PanicInRun));
        assert_eq!(
            TestStop::parse("fail_start"),
            Some(TestStop::FailStart(Duration::from_millis(400)))
        );
        assert_eq!(
            TestStop::parse("fail_start:4000"),
            Some(TestStop::FailStart(Duration::from_secs(4)))
        );
        assert_eq!(TestStop::parse("fail_start:soon"), None);
        assert_eq!(
            TestStop::parse("slow_close:1500"),
            Some(TestStop::SlowClose(Duration::from_millis(1500)))
        );
        assert_eq!(TestStop::parse("slow_close:soon"), None);
        assert_eq!(
            TestStop::parse("slow_apply:1500"),
            Some(TestStop::SlowApply(Duration::from_millis(1500)))
        );
        assert_eq!(TestStop::parse("hold_engine:1"), None);
    }

    /// The plain listener's drain is bounded, and the multi-transaction stop
    /// comes at its end, not at the signal (ADR-192): a request that never
    /// finishes no longer holds the process up, and one that can finish
    /// inside the drain is not stopped.
    /// A client's connection that failed before it was accepted is not the
    /// listener's failure, and is not an alarm; running out of descriptors,
    /// buffers or memory is.
    #[test]
    fn only_the_listeners_own_accept_errors_are_reported() {
        use std::io::ErrorKind;
        for kind in
            [ErrorKind::ConnectionAborted, ErrorKind::ConnectionReset, ErrorKind::ConnectionRefused]
        {
            assert!(!accept_error_is_the_listeners(&std::io::Error::from(kind)), "{kind:?}");
        }
        let out_of_descriptors = std::io::Error::from_raw_os_error(24).kind();
        for kind in [out_of_descriptors, ErrorKind::OutOfMemory, ErrorKind::Other] {
            assert!(accept_error_is_the_listeners(&std::io::Error::from(kind)), "{kind:?}");
        }
    }

    /// The HTTP listener counts an accept error that is its own, under its
    /// own label, and one that is a client's going away is not counted.
    #[tokio::test]
    async fn the_http_listener_counts_only_its_own_accept_errors() {
        let counted = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let hook: kimmy_cluster::AcceptErrorHook = Arc::new({
            let counted = Arc::clone(&counted);
            move |listener| {
                assert_eq!(listener, kimmy_cluster::AcceptListener::Http);
                counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        });
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let slot = AcceptErrorSlot::default();
        assert!(slot.set(hook).is_ok());
        let accepting =
            Accepting::from_std(std_listener, ConnectionMemory::of(usize::MAX), slot).unwrap();
        accepting.note(&std::io::Error::from(std::io::ErrorKind::ConnectionAborted));
        accepting.note(&std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        assert_eq!(counted.load(std::sync::atomic::Ordering::Relaxed), 0);
        accepting.note(&std::io::Error::from_raw_os_error(24));
        accepting.note(&std::io::Error::from_raw_os_error(23));
        assert_eq!(counted.load(std::sync::atomic::Ordering::Relaxed), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_plain_drain_is_bounded_and_the_stop_comes_at_its_end() {
        static DROPPED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        struct Dropped;
        impl Drop for Dropped {
            fn drop(&mut self) {
                DROPPED.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        async fn forever() -> &'static str {
            let _dropped = Dropped;
            std::future::pending::<()>().await;
            "never"
        }
        let app = axum::Router::new().route("/forever", axum::routing::get(forever));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (signal, signalled) = tokio::sync::oneshot::channel::<()>();
        // When the stop came. The callback runs on the drain deadline's own
        // task, and axum-server ends `serve` on a timer of its own of the same
        // length, so neither is ordered before the other: the test waits for
        // the callback rather than reading a flag once `serve` has returned.
        // The daemon does not rely on the order either, since its close to
        // writes after `serve` sets the same stop (`Engine::close_writes`).
        let (stopped, mut stop_at) = tokio::sync::oneshot::channel::<tokio::time::Instant>();
        let drain = Duration::from_millis(400);
        let served = tokio::spawn(serve(
            (listener, ConnectionMemory::of(usize::MAX)),
            crate::front::Front::ready(app),
            None,
            async move {
                let _ = signalled.await;
            },
            drain,
            move || {
                let _ = stopped.send(tokio::time::Instant::now());
            },
            Default::default(),
        ));

        // A request in flight that will never finish.
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"GET /forever HTTP/1.1\r\nHost: x\r\n\r\n").await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let signalled_at = tokio::time::Instant::now();
        signal.send(()).unwrap();
        tokio::time::sleep(drain / 2).await;
        assert!(
            stop_at.try_recv().is_err(),
            "the stop came at the signal, before the drain had run"
        );
        let connections = tokio::time::timeout(drain * 4, served)
            .await
            .expect("the drain did not end at its deadline")
            .unwrap()
            .unwrap();
        let stopped_at =
            tokio::time::timeout(drain, stop_at).await.expect("no stop at the deadline").unwrap();
        assert!(stopped_at >= signalled_at + drain, "the stop came before the drain's deadline");
        // The request still in flight is closed with its connection at the
        // deadline, and the connections' end, which the stop waits for
        // before the runtime goes, follows at once.
        tokio::time::timeout(drain, connections)
            .await
            .expect("the connections outlived the drain's deadline");
        assert!(DROPPED.load(std::sync::atomic::Ordering::SeqCst), "the request ran on");
    }

    /// A connection that never finishes its request, half its headers sent,
    /// ends at the drain's deadline with the rest: it held a 0.40.2 stop to
    /// 20 s once the stop waited for connections to end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_connection_with_half_its_headers_ends_at_the_drains_deadline() {
        let app = axum::Router::new().route("/", axum::routing::get(|| async { "ok" }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (signal, signalled) = tokio::sync::oneshot::channel::<()>();
        let drain = Duration::from_millis(400);
        let served = tokio::spawn(serve(
            (listener, ConnectionMemory::of(usize::MAX)),
            crate::front::Front::ready(app),
            None,
            async move {
                let _ = signalled.await;
            },
            drain,
            || {},
            Default::default(),
        ));
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"GET / HTTP/1.1\r\nHost").await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let started = std::time::Instant::now();
        signal.send(()).unwrap();
        let connections = tokio::time::timeout(drain * 4, served).await.unwrap().unwrap().unwrap();
        tokio::time::timeout(drain * 2, connections)
            .await
            .expect("the half-sent request's connection outlived the drain");
        assert!(started.elapsed() < drain * 3, "{:?}", started.elapsed());
        drop(stream);
    }

    /// Serve a router that reports the caller's address, and return where it is.
    async fn serve_echoing_peer(tls: Option<RustlsConfig>) -> SocketAddr {
        async fn peer(ConnectInfo(addr): ConnectInfo<SocketAddr>) -> String {
            addr.to_string()
        }

        /// How long the body was, and the longest header.
        async fn length(request: axum::extract::Request) -> String {
            let header = request.headers().values().map(|value| value.len()).max();
            let body = axum::body::to_bytes(request.into_body(), usize::MAX).await.unwrap();
            assert!(body.iter().enumerate().all(|(n, byte)| *byte == (n % 251) as u8));
            format!("{} {}", body.len(), header.unwrap_or(0))
        }

        let app = axum::Router::new()
            .route("/peer", axum::routing::get(peer))
            .route("/length", axum::routing::post(length));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            // Nothing shuts this down: the test drops it when it is finished.
            let signal = std::future::pending::<()>();
            let _ = serve(
                // As little for each connection as there is with very many of them.
                (listener, ConnectionMemory::of(0)),
                crate::front::Front::ready(app),
                tls,
                signal,
                DRAIN_TIMEOUT,
                || {},
                Default::default(),
            )
            .await;
        });
        addr
    }

    /// A TLS client that trusts exactly the certificate it is given.
    fn client_config(trusted: Vec<u8>) -> tokio_rustls::TlsConnector {
        let mut roots = tokio_rustls::rustls::RootCertStore::empty();
        roots.add(trusted.into()).unwrap();
        let config = tokio_rustls::rustls::ClientConfig::builder_with_provider(
            kimmy_cluster::tls::crypto_provider(),
        )
        .with_safe_default_protocol_versions()
        .expect("ring provider supports default TLS protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
        tokio_rustls::TlsConnector::from(std::sync::Arc::new(config))
    }

    #[tokio::test]
    async fn tls_serves_requests_and_still_reports_the_caller() {
        // Two properties in one request, because the second fails silently.
        // Encryption announces itself when it breaks — a handshake error is
        // loud. Losing `ConnectInfo` does not: requests keep succeeding, and
        // the only symptom is that every caller shares one rate-limit bucket,
        // which nothing in a response would reveal.
        kimmy_cluster::tls::install_provider();
        let (_dir, cert, key, der) = self_signed();

        let tls = RustlsConfig::from_pem_file(&cert, &key).await.expect("load the test cert");
        let addr = serve_echoing_peer(Some(tls)).await;

        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let server_name =
            tokio_rustls::rustls::pki_types::ServerName::try_from("localhost").unwrap().to_owned();
        let mut tls_stream = client_config(der)
            .connect(server_name, stream)
            .await
            .expect("the handshake must succeed against the certificate the server was given");

        tls_stream
            .write_all(b"GET /peer HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut raw = Vec::new();
        tls_stream.read_to_end(&mut raw).await.unwrap();
        let response = String::from_utf8_lossy(&raw);

        assert!(response.starts_with("HTTP/1.1 200"), "expected 200, got: {response}");
        let body = response.rsplit("\r\n\r\n").next().unwrap_or_default();
        assert!(
            body.starts_with("127.0.0.1:"),
            "the peer address must survive the TLS serving stack, or every caller shares one \
             rate-limit bucket; handler saw {body:?}"
        );
    }

    /// With so many connections that one gets the least there is for its buffers, a request is as
    /// long as it may be otherwise: its header, and its body.
    #[tokio::test]
    async fn small_buffers_shorten_no_request() {
        async fn ask(mut stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin) {
            let (header, body) = ("h".repeat(200 * 1024), 3 * 1024 * 1024);
            let head = format!(
                "POST /length HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nX-Long: {header}\r\n\
                 Content-Length: {body}\r\n\r\n"
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            let sent: Vec<u8> = (0..body).map(|n| (n % 251) as u8).collect();
            stream.write_all(&sent).await.unwrap();
            stream.flush().await.unwrap();
            let mut raw = Vec::new();
            stream.read_to_end(&mut raw).await.unwrap();
            let response = String::from_utf8_lossy(&raw);
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            assert!(response.ends_with(&format!("{body} {}", header.len())), "{response}");
        }

        kimmy_cluster::tls::install_provider();
        let (_dir, cert, key, der) = self_signed();
        let tls = RustlsConfig::from_pem_file(&cert, &key).await.unwrap();
        let addr = serve_echoing_peer(Some(tls)).await;
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let name = tokio_rustls::rustls::pki_types::ServerName::try_from("localhost").unwrap();
        ask(client_config(der).connect(name, stream).await.unwrap()).await;

        let addr = serve_echoing_peer(None).await;
        ask(tokio::net::TcpStream::connect(addr).await.unwrap()).await;
    }

    #[tokio::test]
    async fn a_plaintext_client_is_refused_by_a_tls_listener() {
        // Otherwise a misconfigured client could silently fall back to sending
        // credentials in the clear against a port believed to be encrypted.
        kimmy_cluster::tls::install_provider();
        let (_dir, cert, key, _der) = self_signed();

        let tls = RustlsConfig::from_pem_file(&cert, &key).await.unwrap();
        let addr = serve_echoing_peer(Some(tls)).await;

        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET /peer HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut raw = Vec::new();
        let _ = stream.read_to_end(&mut raw).await;

        assert!(
            !String::from_utf8_lossy(&raw).contains("200"),
            "a plaintext request must not be answered by a TLS listener, got {} bytes",
            raw.len()
        );
    }

    #[tokio::test]
    async fn the_plaintext_path_still_reports_the_caller() {
        // The same invariant on the other branch: adding TLS must not quietly
        // change how an unencrypted node sees its callers.
        let addr = serve_echoing_peer(None).await;

        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET /peer HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let response = String::from_utf8_lossy(&raw);

        assert!(response.starts_with("HTTP/1.1 200"), "expected 200, got: {response}");
        let body = response.rsplit("\r\n\r\n").next().unwrap_or_default();
        assert!(body.starts_with("127.0.0.1:"), "handler saw {body:?}");
    }

    #[test]
    fn discovery_is_the_well_known_path_appended_to_the_issuer() {
        // Appended, not URL-joined. RFC 8414 says the path goes on the end of
        // the issuer, and for an issuer that already has a path — which is how
        // Keycloak and Entra ID name realms and tenants — joining would drop
        // it and look for the document at the host root instead.
        assert_eq!(
            discovery_url("https://auth.example.com"),
            "https://auth.example.com/.well-known/openid-configuration"
        );
        assert_eq!(
            discovery_url("https://auth.example.com/realms/kimmy"),
            "https://auth.example.com/realms/kimmy/.well-known/openid-configuration"
        );
        // A trailing slash must not double one, or the provider answers 404.
        assert_eq!(
            discovery_url("https://auth.example.com/"),
            "https://auth.example.com/.well-known/openid-configuration"
        );
    }

    #[test]
    fn a_discovery_document_must_name_the_issuer_it_was_fetched_for() {
        // OpenID Connect Discovery §4.3 / RFC 8414 §3.3. This is what binds
        // the document to the identity being trusted: its jwks_uri decides
        // which signing keys this node accepts tokens against, so anything
        // able to answer for the well-known path would otherwise choose the
        // trust root outright.
        let url = "https://auth.example.com/.well-known/openid-configuration";
        let good = serde_json::json!({
            "issuer": "https://auth.example.com",
            "jwks_uri": "https://auth.example.com/keys",
        });
        assert_eq!(
            jwks_uri_from(&good, "https://auth.example.com", url).unwrap(),
            "https://auth.example.com/keys"
        );

        // A near miss is the case worth pinning: matched byte for byte,
        // exactly as `iss` is matched on a token.
        for named in ["https://auth.example.com/", "https://evil.example.com", "AUTH.EXAMPLE.COM"] {
            let mut document = good.clone();
            document["issuer"] = serde_json::json!(named);
            let err = jwks_uri_from(&document, "https://auth.example.com", url)
                .expect_err(&format!("{named:?} is not the issuer"))
                .to_string();
            assert!(err.contains(named), "the error must name what it found: {err}");
        }

        let mut anonymous = good.clone();
        anonymous.as_object_mut().unwrap().remove("issuer");
        let err = jwks_uri_from(&anonymous, "https://auth.example.com", url).unwrap_err();
        assert!(err.to_string().contains("no issuer"), "unhelpful error: {err}");
    }

    #[test]
    fn a_plaintext_key_set_uri_is_refused_unless_it_is_loopback() {
        // The key set is the trust root. Fetched over plaintext, anyone on the
        // path replaces it and mints tokens this node accepts — and note the
        // jwks_uri need not share a host with the issuer, so an https issuer
        // does not imply an https key set.
        let url = "https://auth.example.com/.well-known/openid-configuration";
        let document = |jwks_uri: &str| serde_json::json!({ "issuer": "https://auth.example.com", "jwks_uri": jwks_uri });

        let err = jwks_uri_from(
            &document("http://auth.example.com/keys"),
            "https://auth.example.com",
            url,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("not https"), "unhelpful error: {err}");

        // Loopback is exempt, which is what keeps a locally-run provider
        // usable — and what the stub in these tests relies on.
        assert!(
            jwks_uri_from(&document("http://127.0.0.1:8080/keys"), "https://auth.example.com", url)
                .is_ok()
        );
    }

    #[test]
    fn only_a_real_loopback_host_is_exempt_from_https() {
        // Prefix-matching the host would accept all three of the first group:
        // a subdomain that merely starts with the address, userinfo hiding the
        // real host after an `@`, and a name nothing here can resolve.
        for url in [
            "http://127.0.0.1.attacker.example/keys",
            "http://127.0.0.1@attacker.example/keys",
            "http://auth.internal/keys",
            "ftp://127.0.0.1/keys",
        ] {
            assert!(!is_secure_url(url), "{url} must not count as secure");
        }
        for url in [
            "https://auth.example.com/keys",
            "http://127.0.0.1/keys",
            "http://127.0.0.53:8080/keys",
            "http://localhost:9000/keys",
            "http://LOCALHOST/keys",
            "http://[::1]:8080/keys",
        ] {
            assert!(is_secure_url(url), "{url} must count as secure");
        }
    }

    /// A stub identity provider: discovery pointing at a key set, both served
    /// once over plain HTTP.
    ///
    /// A stub rather than a live provider on purpose — a test that needs an IdP
    /// reachable is a test that fails for reasons that have nothing to do with
    /// this code.
    async fn stub_idp(jwks_body: &'static str) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let issuer = format!("http://{addr}");
        let discovery = format!(r#"{{"issuer":"{issuer}","jwks_uri":"{issuer}/keys"}}"#);

        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else { return };
                let mut buf = [0u8; 2048];
                let Ok(read) = socket.read(&mut buf).await else { continue };
                let request = String::from_utf8_lossy(&buf[..read]).into_owned();
                let body = if request.contains("/keys") { jwks_body } else { discovery.as_str() };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        issuer
    }

    /// One RSA public key, in the shape a provider publishes it.
    const STUB_JWKS: &str = concat!(
        r#"{"keys":[{"kty":"RSA","alg":"RS256","use":"sig","kid":"stub-key-1","#,
        r#""n":"skSt8G8fV8ZteU7D70PGq2y5Q_dtHnxjsnGfr054ja_rNuLyQxmniWViaLYLNujpZeHR32dx"#,
        r#"Fivh_7sZO9RbsgW_umwV1HCO5EEDMIITwoERFyGxMOeWR8m8ow6KDHI4O0J1Y6maNqU6oBCtyhgy"#,
        r#"-6G91O6q8c2ZzPD7iwSgy1s9uaA88H4w4_sUJ0KIJXO6Kpgo_Qdtm-RHeKG4V_LYWevCfSP9hOUL"#,
        r#"rEI2X9jIi_P1S4OcGj4ieTtF56TA_lYPVw5lBHtNORyliGq6s0knhOzx5DMlsrWBhv7cD8XgHpK0"#,
        r#"pU0TVkrUDf_KcCLd3H5uyw7k3RzaK670bmwF1bpskQ","e":"AQAB"}]}"#,
    );

    #[tokio::test]
    async fn the_key_set_is_fetched_through_the_discovery_document() {
        // The whole path an operator depends on: issuer to discovery to
        // jwks_uri to keys. A provider is free to move the key set, which is
        // why the jwks_uri is read every time rather than remembered.
        let issuer = stub_idp(STUB_JWKS).await;
        let keys = fetch_jwks(&jwks_client().unwrap(), &issuer).await.unwrap();

        assert_eq!(keys.keys.len(), 1);
        assert_eq!(keys.keys[0].common.key_id.as_deref(), Some("stub-key-1"));
        assert!(keys.find("stub-key-1").is_some(), "the key must be findable by its id");
    }

    #[tokio::test]
    async fn an_empty_key_set_is_a_failed_fetch_rather_than_a_successful_one() {
        // Installing it would replace a working key set with one that refuses
        // every token, so a provider mid-deploy could lock this node out.
        let issuer = stub_idp(r#"{"keys":[]}"#).await;
        let err = fetch_jwks(&jwks_client().unwrap(), &issuer).await.unwrap_err().to_string();

        assert!(err.contains("empty"), "unhelpful error: {err}");
    }

    #[tokio::test]
    async fn a_discovery_document_with_no_jwks_uri_is_reported_as_such() {
        // The mistake this catches is pointing `issuer` at something that
        // answers JSON but is not an identity provider.
        //
        // The document names the issuer, so this reaches the jwks_uri check
        // rather than stopping at the issuer binding — the two failures are
        // different mistakes and must not be reported as each other.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let body = format!(r#"{{"issuer":"{issuer}"}}"#);
        tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else { return };
            let mut buf = [0u8; 1024];
            let _ = socket.read(&mut buf).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });

        let err = fetch_jwks(&jwks_client().unwrap(), &issuer).await.unwrap_err().to_string();
        assert!(err.contains("jwks_uri"), "unhelpful error: {err}");
    }

    #[tokio::test]
    async fn a_substituted_discovery_document_is_refused_over_the_wire() {
        // The unit test above pins the rule; this pins that `fetch_jwks`
        // actually applies it, rather than the check living somewhere the
        // fetch path never reaches.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        // Answers for the issuer that was asked for, but names another.
        let body =
            r#"{"issuer":"https://evil.example.com","jwks_uri":"https://evil.example.com/keys"}"#;
        tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else { return };
            let mut buf = [0u8; 1024];
            let _ = socket.read(&mut buf).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });

        let err = fetch_jwks(&jwks_client().unwrap(), &issuer).await.unwrap_err().to_string();
        assert!(err.contains("evil.example.com"), "unhelpful error: {err}");
        assert!(err.contains(&issuer), "the error must name what was asked for: {err}");
    }

    #[tokio::test]
    async fn an_unreachable_provider_leaves_the_key_set_already_in_use() {
        // The property that lets a node restart while its identity provider is
        // down: the fetch fails, nothing is installed, and the node serves.
        let verifier = OidcVerifier::new(kimmy_auth::OidcSettings {
            allow_federated_admin: false,
            issuer: "http://127.0.0.1:1".into(),
            audience: "kimmydb".into(),
            roles_claim: "roles".into(),
            role_mappings: Vec::new(),
            require_at_jwt: false,
            subject_claim: None,
        })
        .unwrap();
        let federation = kimmy_api::Federation::new(verifier);
        federation.install_keys(serde_json::from_str(STUB_JWKS).unwrap());

        assert!(fetch_jwks(&jwks_client().unwrap(), "http://127.0.0.1:1").await.is_err());
        assert_eq!(federation.key_count(), 1, "a failed fetch must install nothing");
    }

    // -- Who owns expiry and embeddings, as the daemon wires it (ADR-201) -----

    /// What was logged while the guard lived, on this thread. The tests below
    /// run on a current-thread runtime, so a spawned task logs here too.
    #[derive(Clone, Default)]
    struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Captured;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    impl Captured {
        /// This thread records into the answer for as long as it lives.
        fn record(&self) -> (tracing::subscriber::DefaultGuard, tracing::Dispatch) {
            // A second dispatcher while this records, so another thread's first hit
            // switches no line off (kimmy-api/tests/log_captures.rs).
            let _not_alone = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
            let recording = tracing::subscriber::set_default(
                tracing_subscriber::fmt()
                    .with_writer(self.clone())
                    .with_max_level(tracing::Level::WARN)
                    .without_time()
                    .with_ansi(false)
                    .finish(),
            );
            (recording, _not_alone)
        }

        /// How many warnings name no member able to expire `collection`.
        fn unowned(&self, collection: &str) -> usize {
            String::from_utf8(self.0.lock().unwrap().clone())
                .unwrap()
                .lines()
                .filter(|line| {
                    line.contains("WARN")
                        && line.contains("no member can expire this collection")
                        && line.contains(&format!("collection={collection}"))
                })
                .count()
        }
    }

    /// A state over a store holding `app.sessions` with a TTL index.
    fn ttl_state(dir: &tempfile::TempDir) -> kimmy_api::SharedState {
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.create_collection("app", "sessions").unwrap();
        engine
            .create_index_with(
                "app",
                "sessions",
                vec![kimmy_storage::IndexField::ascending("seen")],
                false,
                Default::default(),
                Some("ttl_seen".into()),
                Some(60),
                None,
            )
            .unwrap();
        let tokens = kimmy_auth::TokenIssuer::new(
            "a-node-ownership-test-secret-a-node-ownership-test-secret",
            3600,
        )
        .unwrap();
        kimmy_api::state_with_egress(
            engine,
            tokens,
            false,
            kimmy_api::RateLimits::disabled(),
            kimmy_api::egress::EgressPolicy::new(kimmy_api::egress::WEBHOOKS, Vec::new()),
        )
        .unwrap()
    }

    /// Run the expiry task as the daemon spawns it with expiry off, and answer how many warnings it gave about `app.sessions` at each minute
    /// in `minutes` (counted from the start, cumulatively).
    async fn unowned_warnings(
        members: Option<kimmy_cluster::Members>,
        minutes: &[u64],
    ) -> Vec<usize> {
        let dir = tempfile::tempdir().unwrap();
        let state = ttl_state(&dir);
        let captured = Captured::default();
        let _recording = captured.record();
        let shutdown = kimmy_task::Shutdown::new();
        let start = tokio::time::Instant::now();
        let task = spawn_expiry(
            Arc::clone(&state),
            members,
            0,
            shutdown.clone(),
            crate::yielding::Cells::new().ttl(),
        );
        let mut counts = Vec::new();
        for minute in minutes {
            tokio::time::sleep_until(start + Duration::from_secs(minute * 60 + 1)).await;
            counts.push(captured.unowned("app.sessions"));
        }
        task.abort();
        counts
    }

    /// A lone member with expiry switched off holds a TTL collection nobody can
    /// expire, and says so, naming it: once within the first check, and not again
    /// until thirty minutes have passed. The expiry pass is not what says it (it
    /// does not run), so this is the task that does, and without it the member
    /// that can see the collection is unowned never says it.
    #[tokio::test(start_paused = true)]
    async fn a_lone_member_with_expiry_off_warns_that_nobody_expires_its_ttl_collections() {
        let counts = unowned_warnings(None, &[0, 1, 2, 10, 29, 31]).await;
        assert_eq!(counts, [0, 1, 1, 1, 1, 2], "not before membership forms, then once per 30 min");
    }

    /// And clustered: this member has expiry off, and its one peer does not hold
    /// the index, so no member can expire the collection.
    #[tokio::test(start_paused = true)]
    async fn a_clustered_member_with_expiry_off_warns_when_no_holder_can_expire() {
        let members = kimmy_cluster::Members::default();
        let peer = kimmy_core::NodeId::from_bytes([0x22; 16]);
        members.insert_for_test("127.0.0.1:7002".parse().unwrap(), peer);
        members.record_peer_facts_for_test(
            peer,
            kimmy_cluster::Facts { boot: vec![2; 16], ..Default::default() },
            Duration::ZERO,
        );
        members.set_facts_source(Arc::new(|| kimmy_cluster::Facts {
            boot: vec![1; 16],
            ttl_disabled: true,
            ..Default::default()
        }));
        let counts = unowned_warnings(Some(members), &[1, 2, 31]).await;
        assert_eq!(counts, [1, 1, 2]);
    }

    /// The embedding worker's owner check asks among the members that may own
    /// embeddings: this member, catching up, owns none, and its peer owns every
    /// collection. Owning everything instead would embed on a store that is not
    /// yet whole.
    #[test]
    fn the_embedding_owner_check_leaves_out_a_member_that_is_catching_up() {
        let me = kimmy_core::NodeId::from_bytes([0x11; 16]);
        let members = kimmy_cluster::Members::default();
        let peer = kimmy_core::NodeId::from_bytes([0x22; 16]);
        members.insert_for_test("127.0.0.1:7002".parse().unwrap(), peer);
        members.record_peer_facts_for_test(
            peer,
            kimmy_cluster::Facts { boot: vec![2; 16], ..Default::default() },
            Duration::ZERO,
        );
        members.set_facts_source(Arc::new(|| kimmy_cluster::Facts {
            boot: vec![1; 16],
            catching_up: true,
            ..Default::default()
        }));
        let check =
            embedding_owner_check(me, Some(members), None, true).expect("clustered: a check");
        for key in (0..20).map(|i| format!("app/c{i}")) {
            assert!(!check(&key), "{key}: a catching-up member embeds nothing");
        }
    }

    /// Without clustering the worker gets no owner check, so it owns everything
    /// and never re-evaluates ownership (the worker's own tests pin that a worker
    /// with no check rescans nothing): a lone member's start rescans nothing,
    /// since it never defers and so has no gap to close.
    #[test]
    fn a_lone_members_worker_gets_no_owner_check_and_rescans_nothing_at_start() {
        let me = kimmy_core::NodeId::from_bytes([0x11; 16]);
        assert!(
            embedding_owner_check(me, None, None, false).is_none(),
            "no check without clustering"
        );

        // A clustered member with no membership has no block to carry the bit, and
        // the marker alone keeps its worker from embedding.
        let dir = tempfile::tempdir().unwrap();
        let catch_up =
            kimmy_cluster::catchup::CatchUp::open(dir.path(), std::time::Duration::from_secs(120));
        let check = embedding_owner_check(me, None, Some(Arc::clone(&catch_up)), true)
            .expect("clustered: a check");
        assert!(check("app/docs"), "no marker, no gate");
        catch_up.mark(kimmy_cluster::CatchUpReason::SeededEmpty).unwrap();
        assert!(!check("app/docs"), "gated while the marker is set");
        catch_up.clear("the test");
        assert!(check("app/docs"));
    }

    /// What a start does about the marker and the replay, for each shape of node.
    #[test]
    fn a_start_arms_the_replay_whenever_clustering_is_on() {
        // Clustering off: nothing to catch up from or to read back; both dropped.
        assert_eq!(
            start_plan(false, false, true),
            StartPlan {
                mark_seeded_empty: false,
                discard_marker: true,
                arm_replay: false,
                forget_replay: true
            }
        );
        // A new store with seeds that name another member: marked, replay armed.
        assert_eq!(
            start_plan(true, true, false),
            StartPlan {
                mark_seeded_empty: true,
                discard_marker: false,
                arm_replay: true,
                forget_replay: false
            }
        );
        // An existing store (a restore, a plain restart): not marked here, and the
        // marker a restore left is kept.
        assert_eq!(
            start_plan(true, true, true),
            StartPlan {
                mark_seeded_empty: false,
                discard_marker: false,
                arm_replay: true,
                forget_replay: false
            }
        );
        // The seed-node pattern: seeds that name only itself, but SWIM peers. The
        // marker is dropped, and the replay stays armed to find a loss and mark
        // the member then.
        for store_existed in [false, true] {
            assert_eq!(
                start_plan(true, false, store_existed),
                StartPlan {
                    mark_seeded_empty: false,
                    discard_marker: true,
                    arm_replay: true,
                    forget_replay: false
                }
            );
        }
    }

    /// **`KIMMY_TEST_FAIL_STORAGE` arms on the first request the front answers
    /// 200**, not when the router is installed. A commit before it, which is
    /// what the tasks spawned ahead of the swap make in the first milliseconds,
    /// and one after a request the router refused, do not take the fault; the
    /// first commit after a served 200 does.
    #[tokio::test]
    async fn the_storage_switch_arms_on_the_first_served_200_and_not_before() {
        use tower::ServiceExt;

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let front = crate::front::Front::new();
        assert!(arm_storage_switch_when_serving(&front, &engine, "wal_write".into()));
        let app = axum::Router::new().route("/ok", axum::routing::get(|| async { "up" }));
        front.install(app);
        let get = |path: &str| {
            axum::http::Request::builder().uri(path).body(axum::body::Body::empty()).unwrap()
        };

        // The first milliseconds: tasks commit, and nothing has been served.
        engine.create_collection("shop", "before").expect("no fault before a served 200");
        // A request the router refuses is not a served 200.
        let refused = front.clone().oneshot(get("/missing")).await.unwrap();
        assert_eq!(refused.status(), axum::http::StatusCode::NOT_FOUND);
        engine.create_collection("shop", "after_a_404").expect("no fault after a 404");

        let served = front.clone().oneshot(get("/ok")).await.unwrap();
        assert_eq!(served.status(), axum::http::StatusCode::OK);
        assert!(
            engine.create_collection("shop", "after_a_200").is_err(),
            "the first commit after a served 200 takes the fault"
        );
    }

    /// A switch that names no backend call arms nothing, and says so at once.
    #[tokio::test]
    async fn a_storage_switch_that_names_no_call_arms_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let front = crate::front::Front::new();
        assert!(!arm_storage_switch_when_serving(&front, &engine, "fsync".into()));
        assert!(!arm_storage_switch_when_serving(&front, &engine, "wal_write@nowhere".into()));
        assert!(arm_storage_switch_when_serving(&front, &engine, "wal_write@write".into()));
    }
}
