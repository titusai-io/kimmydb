//! What an expression holds while it goes on evaluating.
//!
//! The values an expression reads are copies, and one that is held to 16 MiB can be read as
//! often as a request has room to name it: `{$sum: ["$v", "$v", ...]}` has all its operands in
//! hand before it adds the first, five hundred names of a field of 16 MiB are 8 GB, and the
//! limits on what an expression **builds** see a number. So what is in hand while something else
//! is evaluated is counted, over the whole expression and every one it stands in: the operands
//! of an operator before the last, the variables of a `$let` and of a `$lookup`, what an
//! iteration walks and has built so far, and what a literal has built.
//!
//! **Ordinary expressions measure nothing.** An operator with one operand holds nothing while it
//! evaluates it, a value that is neither a string nor made of others is not looked at, and the
//! first [`FREE_VALUES`] that are in hand are not measured: each is at most the largest document,
//! and to measure a value is to walk it, which a `$reduce` that builds an array would do for
//! each of its steps.

use std::cell::Cell;

use bson::{Bson, Document};
use kimmy_core::limits::MAX_DOCUMENT_BYTES;
use kimmy_core::{Error, Result};

use super::sizes::Extent;
use super::{Expr, Scope, bson_bytes};

/// How many values may be in hand that are not measured: what a loop walks, what it has built so
/// far, and an operand beside it.
const FREE_VALUES: usize = 3;

/// The most bytes, as BSON, that the expressions a thread is evaluating may hold beside those: two
/// of the largest documents, so that five of the largest values can be in hand, and one more has
/// been made when it is refused.
pub(crate) const MAX_HELD_BYTES: usize = 2 * MAX_DOCUMENT_BYTES;

/// What every [`Holding`] of a thread holds. An expression is evaluated on one thread.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Held {
    /// The values that were not measured, [`FREE_VALUES`] at most.
    pub(crate) free: usize,
    pub(crate) bytes: usize,
}

thread_local! {
    static HELD: Cell<Held> = const { Cell::new(Held { free: 0, bytes: 0 }) };
}

/// What one place in an evaluation holds, counted until this is dropped.
#[derive(Debug, Default)]
pub(crate) struct Holding {
    held: Held,
    /// It is given back to the thread that counted it.
    here: std::marker::PhantomData<*const ()>,
}

impl Holding {
    /// Count `value`, which stays in hand while something else is evaluated.
    pub(crate) fn hold(&mut self, value: &Bson) -> Result<()> {
        if is_flat(value) || self.hold_free() {
            return Ok(());
        }
        #[cfg(test)]
        MEASURED.set(MEASURED.get() + 1);
        self.hold_to(self.held.bytes.saturating_add(bson_bytes(value)))
    }

    /// Count a value without measuring it, if one more may be.
    fn hold_free(&mut self) -> bool {
        let all = HELD.get();
        let free = all.free < FREE_VALUES;
        if free {
            HELD.set(Held { free: all.free + 1, ..all });
            self.held.free += 1;
        }
        free
    }

    /// Count `bytes` in all, for a builder that has them measured already.
    pub(crate) fn hold_to(&mut self, bytes: usize) -> Result<()> {
        let all = HELD.get();
        let held = all.bytes.saturating_sub(self.held.bytes).saturating_add(bytes);
        if held > MAX_HELD_BYTES {
            return Err(too_much(held));
        }
        HELD.set(Held { bytes: held, ..all });
        self.held.bytes = bytes;
        Ok(())
    }

    /// Count the elements of an array that is walked while each is asked something.
    pub(crate) fn hold_all(&mut self, items: &[Bson]) -> Result<()> {
        if items.is_empty() || self.hold_free() {
            return Ok(());
        }
        #[cfg(test)]
        MEASURED.set(MEASURED.get() + 1);
        // Numbers alone are counted too: there can be a million of them.
        self.hold_to(self.held.bytes.saturating_add(Extent::of_array(items.iter()).bytes))
    }

    /// Count a document that something is put into.
    pub(super) fn hold_document(&mut self, doc: &Document) -> Result<()> {
        if self.hold_free() {
            return Ok(());
        }
        #[cfg(test)]
        MEASURED.set(MEASURED.get() + 1);
        self.hold_to(self.held.bytes.saturating_add(Extent::of_document(doc).bytes))
    }

    /// The values of `exprs`, in order, each counted.
    pub(super) fn values(&mut self, exprs: &[Expr], scope: &Scope<'_>) -> Result<Vec<Bson>> {
        let mut values = Vec::with_capacity(exprs.len());
        for expr in exprs {
            let value = expr.eval_in(scope)?;
            self.hold(&value)?;
            values.push(value);
        }
        Ok(values)
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        if self.held != Held::default() {
            let all = HELD.get();
            HELD.set(Held {
                free: all.free.saturating_sub(self.held.free),
                bytes: all.bytes.saturating_sub(self.held.bytes),
            });
        }
    }
}

#[cold]
fn too_much(bytes: usize) -> Error {
    Error::ValueTooLarge {
        what: "what the expression holds beside its first three values",
        bytes,
        max: MAX_HELD_BYTES,
        limit: "32 MiB limit of an expression".into(),
        remedy: "read a large field fewer times, or a smaller part of it",
    }
}

/// Whether `value` takes little whatever it is, so that it is not counted.
pub(super) fn is_flat(value: &Bson) -> bool {
    !matches!(
        value,
        Bson::Array(_)
            | Bson::Document(_)
            | Bson::String(_)
            | Bson::Symbol(_)
            | Bson::Binary(_)
            | Bson::RegularExpression(_)
            | Bson::JavaScriptCode(_)
            | Bson::JavaScriptCodeWithScope(_)
    )
}

/// The operands of one operator, in order. Each is counted while the ones after it are
/// evaluated: the last is not, nor is any that only constants follow, which are in the request.
pub(super) fn operands(exprs: &[Expr], scope: &Scope<'_>) -> Result<Vec<Bson>> {
    let last = exprs.iter().rposition(|e| !matches!(e, Expr::Literal(_))).unwrap_or(0);
    let mut held = Holding::default();
    let mut values = Vec::with_capacity(exprs.len());
    for (n, expr) in exprs.iter().enumerate() {
        let value = expr.eval_in(scope)?;
        if n < last {
            held.hold(&value)?;
        }
        values.push(value);
    }
    Ok(values)
}

/// How many values this thread has measured to hold them.
#[cfg(test)]
pub(crate) fn measured() -> usize {
    MEASURED.get()
}

#[cfg(test)]
thread_local! {
    static MEASURED: Cell<usize> = const { Cell::new(0) };
}

/// What this thread holds, for the tests that ask that nothing is left.
#[cfg(test)]
pub(crate) fn held() -> Held {
    HELD.get()
}
