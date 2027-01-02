//! What the listing, the removal and the counts of a webhook with a long filter allocate, measured
//! with a counting allocator. An earlier release can have left such a webhook, which decoded takes a tenth
//! of a small member, and neither needs its filter decoded more than once, the listing not at all.
//!
//! One test function, so nothing else allocates while one is measured.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use kimmy_api::egress::{EgressPolicy, WEBHOOKS};
use kimmy_api::webhooks::{WEBHOOKS_COLLECTION, WEBHOOKS_DB};
use kimmy_auth::TokenIssuer;
use kimmy_storage::Engine;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grown(by: usize) {
    let now = LIVE.fetch_add(by, Ordering::Relaxed) + by;
    PEAK.fetch_max(now, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            grown(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// The most that `f` had allocated at one time, beyond what was there before it.
fn most_of<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let value = f();
    (value, PEAK.load(Ordering::Relaxed).saturating_sub(before))
}

#[test]
fn a_long_filter_is_decoded_to_remove_a_webhook_and_not_to_list_or_count_it() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let tokens = TokenIssuer::new("an-adequately-long-test-secret-for-hs256", 3600).unwrap();
    let egress = || EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    let state = kimmy_api::state_with_egress(
        engine,
        tokens,
        false,
        kimmy_api::RateLimits::disabled(),
        egress(),
    )
    .unwrap();
    let root = kimmy_api::state::Auth(kimmy_auth::Principal::new(
        "root",
        vec![kimmy_auth::Grant::superuser()],
    ));
    state.engine.create_collection("shop", "orders").unwrap();
    let request = serde_json::from_value(serde_json::json!({ "url": "http://127.0.0.1:9/hook" }));
    let request: kimmy_api::webhooks::RegisterRequest = request.unwrap();
    let created = runtime
        .block_on(kimmy_api::webhooks::register(
            &state,
            &root,
            "shop",
            "orders",
            &request,
            &egress(),
        ))
        .unwrap();
    let id = created["id"].as_str().unwrap();
    let meta = state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap();
    let key = kimmy_core::DocId::String(id.to_string());
    let mut record = state.engine.get(&meta, &key).unwrap().unwrap();
    let list: Vec<bson::Bson> = (0..50_000).map(|_| bson::bson!([1])).collect();
    record.insert("filter", bson::doc! { "n": { "$in": list } });
    state.engine.replace(&meta, &key, record, false).unwrap();

    let (decoded, of_one) = most_of(|| state.engine.get(&meta, &key).unwrap().unwrap());
    drop(decoded);

    let (listing, of_listing) = most_of(|| {
        runtime.block_on(kimmy_api::webhooks::listing(&state, &root, "shop", "orders")).unwrap()
    });
    assert!(listing.len() > 200_000, "the filter is in it");
    drop(listing);

    let (semantic, of_count) =
        most_of(|| kimmy_api::semantic::precheck_semantic_cap(&state, "shop", "orders"));
    semantic.unwrap();
    let (counts, of_scrape) = most_of(|| kimmy_api::dispatch::subscription_counts(&state).unwrap());
    assert_eq!((counts.active, counts.unreadable), (1, 0));

    let (wrong, of_wrong) =
        most_of(|| kimmy_api::webhooks::remove(&state, &root, "shop", "other", id));
    assert!(wrong.is_err());

    let (removed, of_removal) =
        most_of(|| kimmy_api::webhooks::remove(&state, &root, "shop", "orders", id).unwrap());
    assert_eq!(removed["removed"], true);

    println!(
        "decoded {of_one}, listing {of_listing}, removal {of_removal}, wrong-coll {of_wrong}, \
         semantic count {of_count}, scrape {of_scrape}"
    );
    assert!(of_count < of_one / 8, "semantic count {of_count} of {of_one}");
    assert!(of_scrape < of_one / 8, "scrape {of_scrape} of {of_one}");
    assert!(of_wrong < of_one / 8, "wrong-collection removal {of_wrong} of {of_one}");
    assert!(of_listing < of_one / 2, "listing {of_listing} of {of_one}");
    assert!(of_removal < of_one * 3 / 2, "removal {of_removal} of {of_one}");
}
