//! Embeddings and vector search for KimmyDB.
//!
//! Providers turn text into vectors; the embedding worker keeps them in sync
//! with documents by consuming the oplog; the index makes them searchable.
//!
//! The provider is the only part that reaches outside the process, which is
//! why embedding runs off the write path — a write must never block on a
//! remote call or on model inference.

#![allow(dead_code)]

mod budget;
pub mod cache;
mod dump;
pub mod error;
pub mod index;
#[cfg(feature = "local-embeddings")]
pub mod local;
pub mod policy;
pub mod provider;
pub mod search;
pub mod worker;

pub use cache::{
    Access, DEFAULT_BUILD_CONCURRENCY, DEFAULT_MAX_BYTES as DEFAULT_INDEX_CACHE_BYTES,
    EXACT_SCANS_PER_COLLECTION, IndexCache, Staging, min_vectors_for,
};
pub use error::{Result, TransportKind, VectorError};

/// Whether this build can embed in-process.
///
/// A build property rather than a configuration one, and the only reason a
/// `local` provider is refused on one node and accepted on another. Asked at
/// runtime so the API can advertise it: a client configuring embeddings
/// otherwise learns this by being refused.
pub fn local_embeddings_available() -> bool {
    cfg!(feature = "local-embeddings")
}

pub use index::HnswIndex;
pub use policy::{PolicyError, ProviderPolicy};
pub use provider::{EmbeddingProvider, build, provider_totals};
pub use search::{
    Hit, SearchOptions, keyword_search, reciprocal_rank_fusion, vector_search,
    weighted_reciprocal_rank_fusion,
};
pub use worker::{BatchSettings, EmbeddingWorker, Fault, Outcome, OwnerCheck, WorkerCounters};
