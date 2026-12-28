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
//! An operator with one operand holds nothing while it evaluates it, and a value that is neither
//! a string nor made of others is not counted: what an expression over plain fields pays is a
//! look at the kind of each value.

use std::cell::Cell;

use bson::Bson;
use kimmy_core::limits::MAX_DOCUMENT_BYTES;
use kimmy_core::{Error, Result};

use super::sizes::Extent;
use super::{Expr, Scope, bson_bytes};

/// The most bytes, as BSON, that the expressions a thread is evaluating may hold in all: four
/// times the largest document, and the largest value.
pub(crate) const MAX_HELD_BYTES: usize = 4 * MAX_DOCUMENT_BYTES;

thread_local! {
    /// What every [`Holding`] of this thread holds. An expression is evaluated on one thread.
    static HELD: Cell<usize> = const { Cell::new(0) };
}

/// What one place in an evaluation holds, counted until this is dropped.
#[derive(Debug, Default)]
pub(crate) struct Holding {
    bytes: usize,
    /// It is given back to the thread that counted it.
    here: std::marker::PhantomData<*const ()>,
}

impl Holding {
    /// Count `value`, which stays in hand while something else is evaluated.
    pub(crate) fn hold(&mut self, value: &Bson) -> Result<()> {
        if is_flat(value) {
            return Ok(());
        }
        self.hold_to(self.bytes.saturating_add(bson_bytes(value)))
    }

    /// Count `bytes` in all, for a builder that has them counted already.
    pub(crate) fn hold_to(&mut self, bytes: usize) -> Result<()> {
        let all = HELD.get().saturating_sub(self.bytes).saturating_add(bytes);
        if all > MAX_HELD_BYTES {
            return Err(Error::ValueTooLarge {
                what: "what the expression holds at once",
                bytes: all,
                max: MAX_HELD_BYTES,
                limit: "64 MiB limit of an expression".into(),
                remedy: "read a large field fewer times, or a smaller part of it",
            });
        }
        HELD.set(all);
        self.bytes = bytes;
        Ok(())
    }

    /// Count the elements of an array that is walked while each is asked something.
    pub(super) fn hold_all(&mut self, items: &[Bson]) -> Result<()> {
        // Numbers alone are counted too: there can be a million of them.
        self.hold_to(self.bytes.saturating_add(Extent::of_array(items.iter()).bytes))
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
        if self.bytes > 0 {
            HELD.set(HELD.get().saturating_sub(self.bytes));
        }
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

/// What this thread holds, for the tests that ask that nothing is left.
#[cfg(test)]
pub(crate) fn held() -> usize {
    HELD.get()
}
