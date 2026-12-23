//! Bounded, sharded TTL cache of verified JWT principals (ADR-296).
//!
//! Caches only the pure cryptographic signature and claim verification step
//! (`TokenIssuer::verify_with_bounds` and `OidcVerifier::verify_with_bounds`):
//!
//! - Raw bearer tokens are never retained in memory; entries are keyed by
//!   `SHA-256(token)` paired with the active OIDC JWKS generation (`Option<u64>`).
//! - Cache hits take only a shard read lock (zero write-lock contention) and
//!   re-check monotonic TTL (`cached_until`), wall-clock expiry (`exp`), and
//!   optional not-before (`nbf`). Any bound failure falls through as a miss to
//!   canonical verification so exact error and leeway behaviour is preserved.
//! - Callers still run [`crate::sessions::Sessions::check`], federated stored
//!   role resolution (`resolve_roles`), and per-principal rate limiting on every
//!   request, preserving zero-staleness revocation and role-edit semantics.
//! - Failed verifications are never cached.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kimmy_auth::Principal;
use parking_lot::RwLock;
use sha2::{Digest, Sha256};

/// Default time-to-live for a cached verified token entry.
pub const DEFAULT_TTL: Duration = Duration::from_secs(30);

/// Number of independent lock shards (power of two).
pub const SHARDS: usize = 16;

/// Hard entry cap per shard.
pub const MAX_ENTRIES_PER_SHARD: usize = 128;

/// Hard entry cap across the whole cache (`SHARDS * MAX_ENTRIES_PER_SHARD`).
pub const MAX_ENTRIES: usize = SHARDS * MAX_ENTRIES_PER_SHARD;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct CacheKey {
    token_hash: [u8; 32],
    federation_gen: Option<u64>,
}

#[derive(Clone, Debug)]
struct CacheEntry {
    principal: Arc<Principal>,
    exp: u64,
    nbf: Option<u64>,
    cached_until: Instant,
}

/// Sharded, bounded, read-mostly cache of verified JWT principals.
pub struct VerifiedTokenCache {
    ttl: Duration,
    shards: [RwLock<HashMap<CacheKey, CacheEntry>>; SHARDS],
}

impl Default for VerifiedTokenCache {
    fn default() -> Self {
        Self::new()
    }
}

impl VerifiedTokenCache {
    /// Construct a cache with [`DEFAULT_TTL`].
    pub fn new() -> Self {
        Self::with_ttl(DEFAULT_TTL)
    }

    /// Construct a cache with an explicit TTL.
    pub fn with_ttl(ttl: Duration) -> Self {
        Self { ttl, shards: std::array::from_fn(|_| RwLock::new(HashMap::new())) }
    }

    /// Compute the SHA-256 digest used as the cache key for a bearer token.
    #[inline]
    pub fn hash_token(token: &str) -> [u8; 32] {
        Sha256::digest(token.as_bytes()).into()
    }

    /// Look up a cached principal using the current monotonic and wall clocks.
    pub fn get(&self, token: &str, federation_gen: Option<u64>) -> Option<Arc<Principal>> {
        self.get_hashed(Self::hash_token(token), federation_gen)
    }

    /// Look up a cached principal by pre-computed token hash using the current clocks.
    pub(crate) fn get_hashed(
        &self,
        token_hash: [u8; 32],
        federation_gen: Option<u64>,
    ) -> Option<Arc<Principal>> {
        let now_unix = now_unix_secs()?;
        self.get_hashed_at(token_hash, federation_gen, Instant::now(), now_unix)
    }

    /// Deterministic lookup with injectable clocks (for unit tests).
    pub fn get_at(
        &self,
        token: &str,
        federation_gen: Option<u64>,
        now_mono: Instant,
        now_unix: u64,
    ) -> Option<Arc<Principal>> {
        self.get_hashed_at(Self::hash_token(token), federation_gen, now_mono, now_unix)
    }

    /// Deterministic lookup by pre-computed hash with injectable clocks.
    pub(crate) fn get_hashed_at(
        &self,
        token_hash: [u8; 32],
        federation_gen: Option<u64>,
        now_mono: Instant,
        now_unix: u64,
    ) -> Option<Arc<Principal>> {
        let key = CacheKey { token_hash, federation_gen };
        let shard = &self.shards[shard_index(&token_hash)];
        let guard = shard.read();
        let entry = guard.get(&key)?;
        if entry_is_valid(entry, now_mono, now_unix) {
            Some(Arc::clone(&entry.principal))
        } else {
            None
        }
    }

    /// Insert a verified principal using the current monotonic and wall clocks.
    pub fn insert(
        &self,
        token: &str,
        federation_gen: Option<u64>,
        principal: Arc<Principal>,
        exp: u64,
        nbf: Option<u64>,
    ) {
        self.insert_hashed(Self::hash_token(token), federation_gen, principal, exp, nbf);
    }

    /// Insert a verified principal by pre-computed hash using the current clocks.
    pub(crate) fn insert_hashed(
        &self,
        token_hash: [u8; 32],
        federation_gen: Option<u64>,
        principal: Arc<Principal>,
        exp: u64,
        nbf: Option<u64>,
    ) {
        let Some(now_unix) = now_unix_secs() else {
            return;
        };
        self.insert_hashed_at(
            token_hash,
            federation_gen,
            principal,
            exp,
            nbf,
            Instant::now(),
            now_unix,
        );
    }

    /// Deterministic insert with injectable clocks (for unit tests).
    #[allow(clippy::too_many_arguments)]
    pub fn insert_at(
        &self,
        token: &str,
        federation_gen: Option<u64>,
        principal: Arc<Principal>,
        exp: u64,
        nbf: Option<u64>,
        now_mono: Instant,
        now_unix: u64,
    ) {
        self.insert_hashed_at(
            Self::hash_token(token),
            federation_gen,
            principal,
            exp,
            nbf,
            now_mono,
            now_unix,
        );
    }

    /// Deterministic insert by pre-computed hash with injectable clocks.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_hashed_at(
        &self,
        token_hash: [u8; 32],
        federation_gen: Option<u64>,
        principal: Arc<Principal>,
        exp: u64,
        nbf: Option<u64>,
        now_mono: Instant,
        now_unix: u64,
    ) {
        if self.ttl.is_zero() || now_unix >= exp || !nbf.is_none_or(|n| now_unix >= n) {
            return;
        }
        let remaining = Duration::from_secs(exp - now_unix);
        let Some(cached_until) = now_mono.checked_add(self.ttl.min(remaining)) else {
            return;
        };
        let key = CacheKey { token_hash, federation_gen };

        let shard = &self.shards[shard_index(&token_hash)];
        let mut map = shard.write();
        if !map.contains_key(&key) && map.len() >= MAX_ENTRIES_PER_SHARD {
            map.retain(|_, entry| entry_is_valid(entry, now_mono, now_unix));
            if map.len() >= MAX_ENTRIES_PER_SHARD
                && let Some(oldest_key) =
                    map.iter().min_by_key(|(_, entry)| entry.cached_until).map(|(k, _)| *k)
            {
                map.remove(&oldest_key);
            }
        }
        map.insert(key, CacheEntry { principal, exp, nbf, cached_until });
    }

    /// Total entries currently held across all shards.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.read().len()).sum()
    }

    /// Whether all shards are currently empty.
    pub fn is_empty(&self) -> bool {
        self.shards.iter().all(|s| s.read().is_empty())
    }
}

#[inline]
fn shard_index(token_hash: &[u8; 32]) -> usize {
    (token_hash[0] as usize) & (SHARDS - 1)
}

#[inline]
fn entry_is_valid(entry: &CacheEntry, now_mono: Instant, now_unix: u64) -> bool {
    now_mono < entry.cached_until && now_unix < entry.exp && entry.nbf.is_none_or(|n| now_unix >= n)
}

#[inline]
fn now_unix_secs() -> Option<u64> {
    SystemTime::now().duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use kimmy_auth::{Action, Grant, Principal};

    use super::*;

    fn principal(name: &str) -> Arc<Principal> {
        Arc::new(Principal::new(name, vec![Grant::new("sales", "orders", vec![Action::Read])]))
    }

    #[test]
    fn hit_avoids_reverify_and_short_ttl_expiry_forces_reverify() {
        let cache = VerifiedTokenCache::with_ttl(Duration::from_secs(5));
        let t0 = Instant::now();
        let unix0 = 1_700_000_000u64;
        let verify_calls = AtomicUsize::new(0);

        let lookup_or_verify = |now_mono: Instant, now_unix: u64| -> Arc<Principal> {
            if let Some(hit) = cache.get_at("tok-1", None, now_mono, now_unix) {
                return hit;
            }
            verify_calls.fetch_add(1, Ordering::SeqCst);
            let p = principal("ada");
            cache.insert_at("tok-1", None, Arc::clone(&p), unix0 + 600, None, now_mono, now_unix);
            p
        };

        let p1 = lookup_or_verify(t0, unix0);
        assert_eq!(p1.user, "ada");
        assert_eq!(verify_calls.load(Ordering::SeqCst), 1);

        // Within the 5 s TTL: hits cache without re-verifying.
        let p2 = lookup_or_verify(t0 + Duration::from_secs(4), unix0 + 4);
        assert_eq!(p2.user, "ada");
        assert_eq!(verify_calls.load(Ordering::SeqCst), 1);

        // At and past the 5 s TTL: misses and forces re-verification.
        let p3 = lookup_or_verify(t0 + Duration::from_secs(5), unix0 + 5);
        assert_eq!(p3.user, "ada");
        assert_eq!(verify_calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn cached_until_is_clamped_to_exp_and_wall_clock_expiry_refuses_hit() {
        let cache = VerifiedTokenCache::with_ttl(Duration::from_secs(30));
        let t0 = Instant::now();
        let unix0 = 1_700_000_000u64;

        // Token expires in 10 s, shorter than the 30 s cache TTL.
        cache.insert_at("short-lived", None, principal("ada"), unix0 + 10, None, t0, unix0);

        // Still valid at +9 s.
        assert!(
            cache.get_at("short-lived", None, t0 + Duration::from_secs(9), unix0 + 9).is_some()
        );
        // Monotonic bound clamped to exp: at +10 s even if wall clock lagged, must miss.
        assert!(
            cache.get_at("short-lived", None, t0 + Duration::from_secs(10), unix0 + 9).is_none()
        );

        // Wall-clock jump past exp: even 1 ms after insert on monotonic clock, must miss.
        cache.insert_at("wall-jump", None, principal("ada"), unix0 + 60, None, t0, unix0);
        assert!(
            cache.get_at("wall-jump", None, t0 + Duration::from_millis(1), unix0 + 60).is_none()
        );
        assert!(
            cache.get_at("wall-jump", None, t0 + Duration::from_millis(1), unix0 + 61).is_none()
        );
    }

    #[test]
    fn nbf_is_enforced_on_insert_and_on_hit_including_backwards_clock_jump() {
        let cache = VerifiedTokenCache::with_ttl(Duration::from_secs(30));
        let t0 = Instant::now();
        let unix0 = 1_700_000_000u64;

        // Future nbf (e.g., accepted only due to OIDC leeway) must never be cached.
        cache.insert_at(
            "future-nbf",
            Some(1),
            principal("ada"),
            unix0 + 600,
            Some(unix0 + 5),
            t0,
            unix0,
        );
        assert!(cache.is_empty());
        assert!(cache.get_at("future-nbf", Some(1), t0, unix0).is_none());

        // Valid nbf <= now_unix is cached and hits at now_unix >= nbf.
        cache.insert_at(
            "valid-nbf",
            Some(1),
            principal("ada"),
            unix0 + 600,
            Some(unix0),
            t0,
            unix0,
        );
        assert!(cache.get_at("valid-nbf", Some(1), t0, unix0).is_some());

        // If wall clock jumps backwards below nbf, cache refuses the hit.
        assert!(
            cache.get_at("valid-nbf", Some(1), t0 + Duration::from_secs(1), unix0 - 1).is_none()
        );
    }

    #[test]
    fn federation_gen_bump_immediately_invalidates_prior_entries() {
        let cache = VerifiedTokenCache::with_ttl(Duration::from_secs(30));
        let t0 = Instant::now();
        let unix0 = 1_700_000_000u64;

        cache.insert_at("fed-tok", Some(1), principal("ada"), unix0 + 600, None, t0, unix0);
        assert!(cache.get_at("fed-tok", Some(1), t0, unix0).is_some());
        assert!(
            cache.get_at("fed-tok", Some(2), t0, unix0).is_none(),
            "new JWKS generation must immediately miss prior entries"
        );
        assert!(
            cache.get_at("fed-tok", None, t0, unix0).is_none(),
            "absent federation generation must not collide with federated entries"
        );
    }

    #[test]
    fn hard_cap_holds_under_flood_and_expired_entries_evict_before_live_ones() {
        let cache = VerifiedTokenCache::with_ttl(Duration::from_secs(30));
        let t0 = Instant::now();
        let unix0 = 1_700_000_000u64;

        // Flood with 10,000 distinct tokens.
        for i in 0..10_000usize {
            let tok = format!("flood-token-{i}");
            cache.insert_at(&tok, None, principal("u"), unix0 + 600, None, t0, unix0);
        }
        assert!(cache.len() <= MAX_ENTRIES, "cache len {} exceeded {MAX_ENTRIES}", cache.len());
        for shard in &cache.shards {
            assert!(shard.read().len() <= MAX_ENTRIES_PER_SHARD);
        }

        // Targeted single-shard test: fill shard 0 with 127 short-lived (expired at t1)
        // entries plus 1 long-lived entry, then insert another entry at t1. The expired
        // entries must be purged first while the live entry survives.
        let shard_cache = VerifiedTokenCache::with_ttl(Duration::from_secs(30));
        let mut shard0_tokens = Vec::with_capacity(MAX_ENTRIES_PER_SHARD + 1);
        for n in 0usize.. {
            let tok = format!("s0-tok-{n}");
            if shard_index(&VerifiedTokenCache::hash_token(&tok)) == 0 {
                shard0_tokens.push(tok);
                if shard0_tokens.len() == MAX_ENTRIES_PER_SHARD + 1 {
                    break;
                }
            }
        }
        let live_tok = &shard0_tokens[0];
        shard_cache.insert_at(live_tok, None, principal("live"), unix0 + 600, None, t0, unix0);
        for tok in &shard0_tokens[1..MAX_ENTRIES_PER_SHARD] {
            // Expires at unix0 + 5.
            shard_cache.insert_at(tok, None, principal("stale"), unix0 + 5, None, t0, unix0);
        }
        assert_eq!(shard_cache.shards[0].read().len(), MAX_ENTRIES_PER_SHARD);

        // Advance to +10 s: the 127 short entries are expired, live_tok is still valid.
        let t1 = t0 + Duration::from_secs(10);
        let unix1 = unix0 + 10;
        let newcomer = &shard0_tokens[MAX_ENTRIES_PER_SHARD];
        shard_cache.insert_at(newcomer, None, principal("new"), unix1 + 600, None, t1, unix1);

        assert_eq!(
            shard_cache.shards[0].read().len(),
            2,
            "expired entries should have been purged before evicting live entries"
        );
        assert!(shard_cache.get_at(live_tok, None, t1, unix1).is_some());
        assert!(shard_cache.get_at(newcomer, None, t1, unix1).is_some());

        // When all entries in a shard are live, the earliest cached_until is evicted.
        let lru_cache = VerifiedTokenCache::with_ttl(Duration::from_secs(30));
        // Earliest expiry goes in at index 0 (expires in 2 s).
        lru_cache.insert_at(
            &shard0_tokens[0],
            None,
            principal("earliest"),
            unix0 + 2,
            None,
            t0,
            unix0,
        );
        for tok in &shard0_tokens[1..MAX_ENTRIES_PER_SHARD] {
            lru_cache.insert_at(tok, None, principal("later"), unix0 + 600, None, t0, unix0);
        }
        lru_cache.insert_at(
            &shard0_tokens[MAX_ENTRIES_PER_SHARD],
            None,
            principal("extra"),
            unix0 + 600,
            None,
            t0,
            unix0,
        );
        assert_eq!(lru_cache.shards[0].read().len(), MAX_ENTRIES_PER_SHARD);
        assert!(
            lru_cache.get_at(&shard0_tokens[0], None, t0, unix0).is_none(),
            "entry with earliest cached_until must be evicted first"
        );
        assert!(lru_cache.get_at(&shard0_tokens[1], None, t0, unix0).is_some());
        assert!(lru_cache.get_at(&shard0_tokens[MAX_ENTRIES_PER_SHARD], None, t0, unix0).is_some());
    }

    #[test]
    fn invalid_or_already_expired_bounds_are_never_cached() {
        let cache = VerifiedTokenCache::with_ttl(Duration::from_secs(30));
        let t0 = Instant::now();
        let unix0 = 1_700_000_000u64;

        // Already expired (`exp <= now_unix`).
        cache.insert_at("expired-eq", None, principal("a"), unix0, None, t0, unix0);
        cache.insert_at("expired-lt", None, principal("a"), unix0 - 1, None, t0, unix0);
        // Unparseable sentinel bounds (`exp = 0` or `nbf = Some(u64::MAX)`).
        cache.insert_at("bad-exp", None, principal("a"), 0, None, t0, unix0);
        cache.insert_at("bad-nbf", None, principal("a"), unix0 + 600, Some(u64::MAX), t0, unix0);

        assert!(cache.is_empty(), "none of these invalid/expired entries may be cached");

        // Zero-TTL cache also caches nothing.
        let zero = VerifiedTokenCache::with_ttl(Duration::ZERO);
        zero.insert_at("tok", None, principal("a"), unix0 + 600, None, t0, unix0);
        assert!(zero.is_empty());

        // Overflowing TTL + exp does not panic (checked_add skips caching cleanly).
        let huge = VerifiedTokenCache::with_ttl(Duration::MAX);
        huge.insert_at("huge-tok", None, principal("a"), u64::MAX, None, t0, unix0);
        assert!(huge.is_empty());
    }
}
