//! Which nodes a client can talk to.
//!
//! # Two sources, because neither one answers the question alone
//!
//! **Addresses come from a replicated registry.** Each node writes one record
//! naming itself and the endpoint it advertises, into `__kimmy.__nodes`, and
//! replication carries it everywhere — the same reason the webhook registry is
//! an ordinary collection (ADR-045): it replicates, it is in a backup, it comes
//! back on restore, and it needs no second transport.
//!
//! The obvious alternative was to read addresses out of SWIM. It cannot work
//! without changing what SWIM carries: `Member` is `{addr, incarnation, node}`
//! where `addr` is the *gossip* address, and it is encoded with postcard, which
//! is not self-describing — a new field there is a stop-the-cluster upgrade
//! (ADR-040, ADR-051, ADR-053 were each one). Inferring a client address from a
//! gossip address is a guess that breaks on separate interfaces, TLS
//! termination, container networking and proxies. See ADR-060.
//!
//! **Liveness comes from SWIM**, which is what it is for. So a record says
//! *where*, and membership says *whether* — and an entry nobody can vouch for
//! is reported as `unknown` rather than hidden, because a node whose gossip is
//! partitioned while its HTTP is fine is a real state in a leaderless cluster,
//! and hiding it removes an option exactly when a client needs one.
//!
//! # The registry is an address book, not a heartbeat
//!
//! A node writes its record at startup and only when the content would change.
//! A periodic rewrite would put an entry in the oplog every tick forever, on
//! every node, for information that changes at restart — the failure mode the
//! webhook dispatcher's heartbeat exists to avoid. Freshness of *liveness* is
//! SWIM's job, and it is a better source for it than a timestamp could be.

use axum::extract::State;
use bson::{Document, doc};
use serde_json::{Value, json};
use tracing::{info, warn};

use crate::error::ApiError;
use crate::state::{Auth, SharedState};

/// System database and collection holding node records.
pub const NODES_DB: &str = "__kimmy";
pub const NODES_COLLECTION: &str = "__nodes";

/// Record this node in the registry, so clients can be told about it.
///
/// Idempotent, and **silent when nothing changed**: the record is read first
/// and rewritten only if the endpoint or the build differs. A node that
/// restarts twice an hour should not append to a log every other node then
/// replicates.
///
/// Called at startup with the endpoint an operator says clients should use. It
/// cannot be inferred: a node bound to `0.0.0.0` has no single address, and the
/// address clients reach may belong to a proxy or a service rather than to this
/// process at all.
pub fn register(state: &SharedState, endpoint: &str) -> Result<(), ApiError> {
    let meta = registry(state)?;
    let me = state.engine.node_id().to_string();
    let id = kimmy_core::DocId::String(me.clone());
    let version = env!("CARGO_PKG_VERSION");

    let existing = state.engine.get(&meta, &id)?;
    let unchanged = existing.as_ref().is_some_and(|d| {
        d.get_str("endpoint").is_ok_and(|e| e == endpoint)
            && d.get_str("version").is_ok_and(|v| v == version)
    });
    if unchanged {
        return Ok(());
    }

    let record = doc! {
        "_id": me.clone(),
        "endpoint": endpoint,
        "version": version,
        "updatedMs": kimmy_storage::physical_now_ms() as i64,
    };
    state.engine.replace(&meta, &id, record, true)?;
    info!(node = %me, endpoint, "registered this node in the client topology");
    Ok(())
}

/// The nodes a client may use.
///
/// Authenticated, unlike `/v1/version`: a version is a fact about software,
/// and this is a map of where a deployment's data lives. A client that wants
/// to fail over already holds a token, so nothing needs it earlier.
pub async fn topology(
    State(state): State<SharedState>,
    auth: Auth,
) -> Result<axum::Json<Value>, ApiError> {
    let _ = auth;
    let me = state.engine.node_id();
    // Peers this node currently believes are alive. `Members` holds **peers
    // only** — it can never contain `me` — so this node is added below rather
    // than looked for here. An owner computed over the set alone can never be
    // this node, which is the bug that silently undelivered every clustered
    // webhook (ADR-051).
    let live = state.members().map(|m| m.node_ids()).unwrap_or_default();

    let peers_catching_up: Vec<kimmy_core::NodeId> = state
        .members()
        .map(|m| {
            m.peer_states()
                .into_iter()
                .filter(|(_, s)| *s == kimmy_cluster::PeerState::IneligibleCatchingUp)
                .map(|(n, _)| n)
                .collect()
        })
        .unwrap_or_default();
    let meta = registry(&state)?;
    let mut nodes = Vec::new();
    let mut me_seen = false;

    state.engine.for_each_doc(&meta, kimmy_storage::WalkScope::Request, |id, document| {
        let node = id.to_string();
        let is_me = node == me.to_string();
        me_seen |= is_me;
        // What replication last learned about this peer's distance behind
        // us, when that distance exceeds tombstone retention (ADR-085).
        let stale = node.parse::<kimmy_core::NodeId>().ok().and_then(|n| state.stale_peer(n));
        let mut listed = entry(&document, &node, is_me, is_me || contains(&live, &node), stale);
        // A member that is catching up says so, and how this member sees a peer
        // that is (ADR-202): present only while it holds, so a client that never
        // looks sees the shape it always saw.
        if is_me {
            if let Some(label) = my_catching_up(&state) {
                listed["catchingUp"] = json!(label);
            }
            // The webhook margin check's finding: present only while it holds.
            if let Some(warning) = state.webhook_margin_warning.get() {
                listed["webhookMarginWarning"] = warning.clone();
            }
            add_spent_lives(&state, &mut listed);
        } else if peers_catching_up.iter().any(|n| n.to_string() == node) {
            listed["catchingUp"] = json!(true);
        }
        add_class_view(&state, &mut listed, node.parse().ok(), is_me);
        add_degraded(
            &state,
            &mut listed,
            node.parse().ok(),
            is_me,
            is_me || contains(&live, &node),
        );
        nodes.push(listed);
        Ok(true)
    })?;

    // This node answers, so it is reachable whatever the registry says. A node
    // with no advertised endpoint is still named, because a client that
    // recognizes it has already reached it and needs no address for it.
    if !me_seen {
        nodes.push(json!({
            "node": me.to_string(),
            "endpoint": Value::Null,
            "version": env!("CARGO_PKG_VERSION"),
            "status": "live",
            "self": true,
        }));
        if let Some(label) = my_catching_up(&state) {
            let last = nodes.len() - 1;
            nodes[last]["catchingUp"] = json!(label);
        }
        if let Some(warning) = state.webhook_margin_warning.get() {
            let last = nodes.len() - 1;
            nodes[last]["webhookMarginWarning"] = warning.clone();
        }
        let last = nodes.len() - 1;
        add_spent_lives(&state, &mut nodes[last]);
        add_class_view(&state, &mut nodes[last], Some(me), true);
        add_degraded(&state, &mut nodes[last], Some(me), true, true);
    }

    // Stable order, with this node first: a client reading the list top-down
    // should not be told to move away from the node already answering it.
    nodes.sort_by_key(|n| {
        (!n["self"].as_bool().unwrap_or(false), n["node"].as_str().unwrap_or("").to_string())
    });

    // `view` says whose eyes these are: `yielding` and `classState` are what **this
    // member** sees of each node, from the blocks it holds, and views differ while
    // blocks converge (ADR-213).
    Ok(axum::Json(json!({ "nodes": nodes, "count": nodes.len(), "view": me.to_string() })))
}

/// Add `yielding` (the classes the node yields) and `classState` (how each class
/// stands on it) to a node's entry, as this member sees them (ADR-213).
///
/// For this member, what its own evaluator last decided; for a peer, what its
/// last block said, **present only when this member holds one**: a peer that
/// predates the fields, or that has not been heard, has neither, and a peer whose
/// block lacks a class says `unknown` for it, never `idle`. A node with nothing to
/// say keeps the shape it always had.
fn add_class_view(
    state: &SharedState,
    entry: &mut Value,
    node: Option<kimmy_core::NodeId>,
    is_me: bool,
) {
    use kimmy_cluster::{ClassState, OwnerClass};
    let label = |state: ClassState| match state {
        ClassState::Ok => "ok",
        ClassState::Idle => "idle",
        ClassState::Suspect => "suspect",
        ClassState::Stalled => "stalled",
        ClassState::Unknown => "unknown",
    };
    let (yielding, states): (Vec<&str>, Option<[ClassState; 4]>) = if is_me {
        let Some(handle) = state.metrics.yield_handle() else { return };
        let current = handle.published.current();
        (
            OwnerClass::ALL
                .into_iter()
                .filter(|c| current.yielding.of(*c))
                .map(|c| c.label())
                .collect(),
            Some(OwnerClass::ALL.map(|c| current.state.of(c))),
        )
    } else {
        let (Some(node), Some(members)) = (node, state.members()) else { return };
        let view = members.view();
        let Some(block) = view.blocks.get(&node).filter(|_| view.live.contains(&node)) else {
            return;
        };
        (
            OwnerClass::ALL
                .into_iter()
                .filter(|c| block.facts.yielding.of(*c))
                .map(|c| c.label())
                .collect(),
            block.facts.class_state.map(|states| OwnerClass::ALL.map(|c| states.of(c))),
        )
    };
    entry["yielding"] = json!(yielding);
    if let Some(states) = states {
        entry["classState"] = json!({
            "ttl": label(states[0]),
            "webhooks": label(states[1]),
            "embeddings": label(states[2]),
            "summaries": label(states[3]),
        });
    }
}

/// Add `degraded` to a node's entry, as this member sees it (ADR-220): `"writer"`
/// while its single writer has been held past the wedge bound, `"runtime"` while
/// its async runtime has stalled within the last judged ticks, and absent
/// otherwise.
///
/// **Advisory:** writes and owner work on that member may stall; reads may still be
/// served; prefer a node without it. It says nothing of a member that is merely
/// catching up (`catchingUp` says that) or whose classes are stalled (`classState`).
/// Computed from the writer and the runtime and from nothing about the classes, so
/// it holds while the classes are gated at a wedged writer.
///
/// For this member, what its own evaluator last decided; for a peer, what its last
/// block said, **only while SWIM vouches for it** (`live`): a member this one no
/// longer hears is `unknown`, and a block's last words are not a claim about now.
/// **A missing `degraded` is not "healthy"**: a peer of an older build, or one this
/// member holds no block from, has none, and a member warming up says nothing
/// either.
fn add_degraded(
    state: &SharedState,
    entry: &mut Value,
    node: Option<kimmy_core::NodeId>,
    is_me: bool,
    live: bool,
) {
    if !live {
        return;
    }
    let reason = if is_me {
        let Some(handle) = state.metrics.yield_handle() else { return };
        let current = handle.published.current();
        if current.writer_wedged {
            Some("writer")
        } else if current.runtime_stalled {
            Some("runtime")
        } else {
            None
        }
    } else {
        let (Some(node), Some(members)) = (node, state.members()) else { return };
        let view = members.view();
        // A block that is within its lease: one past it says nothing new, and
        // not hearing from a member is not evidence it is well or unwell.
        let Some((block, true)) = view.live_block(&node, std::time::Instant::now()) else {
            return;
        };
        let facts = &block.facts;
        if facts.writer_wedged == Some(true) {
            Some("writer")
        } else if facts.writer_wedged.is_some() && facts.responsive == Some(false) {
            // Only from a block that carries `writer_wedged`, which a 0.44.0
            // build's does not: it advertises `responsive: false` through its
            // whole first thirty seconds, which is warming up and no stall.
            Some("runtime")
        } else {
            None
        }
    };
    if let Some(reason) = reason {
        entry["degraded"] = json!(reason);
    }
}

fn entry(
    document: &Document,
    node: &str,
    is_me: bool,
    live: bool,
    stale: Option<crate::state::StalePeer>,
) -> Value {
    let mut entry = json!({
        "node": node,
        "endpoint": document.get_str("endpoint").ok(),
        "version": document.get_str("version").ok(),
        // `unknown` rather than `down`: this node has not heard from it, which
        // is not the same as it being unreachable from the client.
        "status": if live { "live" } else { "unknown" },
        "self": is_me,
    });
    // Present only while the condition holds: a client that never looks
    // sees the shape it always saw, and one that does look need not
    // distinguish "absent" from "null".
    if let Some(stale) = stale {
        entry["staleSince"] = json!(stale.since_ms);
        entry["behindSecs"] = json!(stale.behind_ms / 1_000);
    }
    entry
}

/// For whom this member waits before it drops the spent lives of merge states (ADR-321), while it waits: a node that is
/// gone for good holds that up until its writes are old, and only the operator can tell it from one that is down.
fn add_spent_lives(state: &SharedState, entry: &mut Value) {
    let Some(wait) = state.members().and_then(|members| members.spent_lives_wait()) else { return };
    if wait.dropped {
        return;
    }
    let nodes: Vec<Value> = wait
        .nodes
        .iter()
        .map(|(node, why)| json!({ "node": node.to_string(), "reason": why.label() }))
        .collect();
    entry["spentLivesWaitFor"] = json!({ "nodes": nodes, "unnamed": wait.unnamed });
}

fn contains(live: &std::collections::BTreeSet<kimmy_core::NodeId>, node: &str) -> bool {
    live.iter().any(|n| n.to_string() == node)
}

/// What this node's own entry says of its catching up: `restore_guard` while its guard holds it
/// (ADR-274), else its marker's state, and nothing where neither does (ADR-202).
fn my_catching_up(state: &SharedState) -> Option<&'static str> {
    state.catch_up()?.refusal_label(std::time::Instant::now())
}

/// Ensure the registry collection exists, and hand back its metadata.
///
/// `create_system_collection`, like the webhook registry: the `__` prefix is
/// reserved and the ordinary path refuses it (ADR-017). Created on first use,
/// so a node that never registers never grows the collection.
fn registry(state: &SharedState) -> Result<kimmy_storage::CollectionMeta, ApiError> {
    match state.engine.get_collection(NODES_DB, NODES_COLLECTION) {
        Ok(meta) => Ok(meta),
        Err(_) => Ok(state.engine.create_system_collection(NODES_DB, NODES_COLLECTION)?),
    }
}

/// The endpoint to advertise, given what an operator configured and where the
/// server is bound.
///
/// Returns `None` when there is nothing honest to say — a wildcard bind with no
/// configured advertisement — because a node that guesses its own address puts
/// a wrong one in front of every client in the cluster.
pub fn advertised_endpoint(
    configured: Option<&str>,
    bind: std::net::SocketAddr,
    tls: bool,
) -> Option<String> {
    if let Some(explicit) = configured {
        return Some(explicit.to_string());
    }
    if bind.ip().is_unspecified() {
        warn!(
            %bind,
            "no server.advertise is set and the bind address is a wildcard, so this node will \
             not appear in /v1/topology; set server.advertise to the URL clients should use"
        );
        return None;
    }
    let scheme = if tls { "https" } else { "http" };
    Some(format!("{scheme}://{bind}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_configured_endpoint_is_used_as_given() {
        let bind = "0.0.0.0:7878".parse().unwrap();
        assert_eq!(
            advertised_endpoint(Some("https://db.example.com"), bind, false).as_deref(),
            Some("https://db.example.com"),
            "an operator's answer wins, because only they know about proxies"
        );
    }

    #[test]
    fn a_concrete_bind_can_speak_for_itself() {
        let bind = "10.0.0.5:7878".parse().unwrap();
        assert_eq!(advertised_endpoint(None, bind, false).as_deref(), Some("http://10.0.0.5:7878"));
        assert_eq!(
            advertised_endpoint(None, bind, true).as_deref(),
            Some("https://10.0.0.5:7878"),
            "the scheme follows whether this node terminates TLS"
        );
    }

    #[test]
    fn a_wildcard_bind_advertises_nothing() {
        // Guessing here would publish a wrong address to every client in the
        // cluster, which is worse than publishing none.
        for bind in ["0.0.0.0:7878", "[::]:7878"] {
            assert_eq!(advertised_endpoint(None, bind.parse().unwrap(), false), None);
        }
    }
}
