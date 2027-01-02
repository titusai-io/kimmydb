//! Leaderless clustering for KimmyDB.
//!
//! SWIM membership via `foca`, DNS and Kubernetes headless-DNS discovery, and
//! version-vector-driven oplog anti-entropy.
//!
//! Two things gossip here, and they are different halves of the same idea.
//!
//! **State** travels by anti-entropy over TCP: [`discovery`] resolves peers,
//! [`protocol`] frames the wire, [`transport`] serves and syncs, and [`peers`]
//! runs the loop. Each node pulls what it lacks from a few peers per round, and
//! data reaches the cluster transitively.
//!
//! **Membership** travels by SWIM over UDP in [`membership`], so the cluster
//! forms a shared opinion about who is alive rather than each node forming its
//! own from failed connections.
//!
//! No leader, no election, no quorum, in either half.

#![allow(dead_code)]

mod behind_park;
pub mod catchup;
pub mod confirm;
pub mod containment;
pub mod discovery;
mod exchange;
pub mod facts;
mod guard_answer;
pub mod guard_rounds;
pub mod health;
pub mod level_clear;
pub mod membership;
pub mod peers;
pub(crate) mod pool;
pub mod protocol;
pub mod push_notify;
pub mod register_repair;
pub mod repair_ledger;
mod said_once;
mod spent_lives;
pub mod stage_scan;
pub mod tls;
pub mod transport;
pub(crate) mod whole_pull_gate;
pub mod yielding;

#[cfg(test)]
mod clock_stop_tests;

#[cfg(test)]
mod codec_tests;

#[cfg(test)]
mod containment_marker_tests;

#[cfg(test)]
mod containment_tests;

#[cfg(test)]
mod gone_arm_replay_tests;

#[cfg(test)]
mod guard_tests;

#[cfg(test)]
mod guard_rounds_tests;

#[cfg(test)]
mod join_retention_tests;

#[cfg(test)]
mod held_pull_choice_tests;

#[cfg(test)]
mod held_pull_turn_tests;

#[cfg(test)]
mod register_detector_cluster_tests;
#[cfg(test)]
mod register_scoped_tests;

#[cfg(test)]
mod third_door_g_tests;

#[cfg(test)]
mod loop_seam;

#[cfg(test)]
mod marks_model;

#[cfg(test)]
mod second_dispatcher;

#[cfg(test)]
mod unknown_fetch_tests;

#[cfg(test)]
mod whole_pull_gate_tests;

pub use confirm::{
    ConfirmConfig, ConfirmHook, ConfirmOutcome, Confirmer, PushSentHook, Resolution,
};
pub use discovery::{DEFAULT_CLUSTER_PORT, ResolveError, SeedSource, names_another_member};
pub use facts::{
    CatchUpReason, ClassState, Facts, FactsSource, MAX_TTL_COLLECTIONS, OwnerClass, PeerState,
    PerClass, StallCause, TtlHeld, Yielding, facts_undecodable_total,
};
pub use health::{DEFAULT_FANOUT, MAX_BACKOFF, PeerHealth, WARN_INTERVAL};
pub use membership::{
    MajorityStatus, Member, Members, PeerView, SeedFeed, ViewBlock, has_majority,
};
pub use peers::{
    ContactEnd, DEFAULT_DIGEST_STALL, DEFAULT_DISCOVERY_INTERVAL, DEFAULT_SYNC_INTERVAL,
    ENTRY_WAIT_BUCKETS_US, Histogram, LagVectors, MAX_PULLS_PER_CONTACT, PULL_BUCKETS_US,
    PullReport, ReplicationConfig, RoundHook, RoundReport, SELF_RECHECK, replicate,
};
pub use push_notify::{
    DEFAULT_PUSH_NOTIFY_DEBOUNCE, MAX_PUSH_NOTIFY_DEBOUNCE_MS, PullWake, PushNotifyCountHook,
};
pub use spent_lives::{SpentLivesWait, WaitsFor, Word};
pub use transport::{
    AcceptErrorHook, AcceptListener, DefinitionJudgement, DigestRepairOutcome, FROZEN_AFTER,
    FROZEN_CONTACTS, Judgement, PeerPosition, PeerStalls, PushHook, REPAIR_ATTEMPTS,
    REPAIR_COOLDOWN_ROUNDS, Repair, RepairCounts, ReplayCounters, ReplayResult, RowResult,
    ServeFailHook, ServeFailure, accept_error_is_the_listeners, replay_counters, serve, serve_with,
    serve_with_wake, sync_once, sync_once_with,
};
