//! A snapshot pull that a TEST drives by hand, page by page, ends. Under `cfg(test)` and the `test-hooks` feature,
//! absent from every build that ships.
//!
//! A test that applies pages itself (`while !progress.is_complete() { … apply_snapshot_page … }`) relies on each page
//! moving the progress. A page can apply Ok and not move it: a purge the page waits on that nothing runs (ADR-189), a
//! clock refusal (U1), a later life's stop. Unbounded, such a loop spins on the test thread at full CPU, where no async
//! hang guard can reach it. Each apply is counted here against a bound sized for the test's world, as a PREMISE: past
//! it the test fails at once, naming what the page applied, and decides no CLAIM.
//!
//! The same holds of a walk of a sender's pages that applies nothing ([`walked`]: it relies on the sender's cursor
//! moving), and of what a test repeats round by round until it has what it wants ([`rounds`]): a pull until it
//! covers the writer, a fixture built again until it fits.
//!
//! kimmy-storage's own integration tests do not see `test-hooks`, so `tests/restore_page_state.rs` carries a copy of
//! [`counted`]: a change here is made there too.

/// Counts one apply of a pull a test drives by hand and hands its result back unchanged: `pages` is the pull's own
/// counter, and `bound` the most pages its world can take (8 for a world of a few documents; otherwise at least four
/// times the most measured). Past the bound: a premise failure, at the caller's line, with the page's result.
#[track_caller]
pub fn counted<T: std::fmt::Debug>(pages: &mut usize, bound: usize, applied: T) -> T {
    *pages += 1;
    assert!(
        *pages <= bound,
        "premise: a pull this test drives by hand ends within {bound} pages; page {pages} applied: {applied:?}"
    );
    applied
}

/// Counts one page of a walk of a sender's pages that a test drives by hand, applying none, and hands the page's
/// `next` back unchanged; `bound` is sized as [`counted`]'s is. Past the bound: a premise failure, at the caller's
/// line, with that cursor.
#[track_caller]
pub fn walked<T: std::fmt::Debug>(pages: &mut usize, bound: usize, next: T) -> T {
    *pages += 1;
    assert!(
        *pages <= bound,
        "premise: a walk of a sender's pages this test drives by hand ends within {bound} pages; page {pages} next: {next:?}"
    );
    next
}

/// Counts one round of what a test repeats by hand until it has what it wants (a pull until it covers the writer, a
/// fixture built again until it fits), and hands the round's outcome back unchanged; `bound` is sized as [`counted`]'s
/// is. Past the bound: a premise failure, at the caller's line, with that outcome.
#[track_caller]
pub fn rounds<T: std::fmt::Debug>(rounds: &mut usize, bound: usize, outcome: T) -> T {
    *rounds += 1;
    assert!(
        *rounds <= bound,
        "premise: what this test repeats by hand has what it wants within {bound} rounds; round {rounds} gave: {outcome:?}"
    );
    outcome
}
