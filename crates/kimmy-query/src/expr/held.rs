//! What an expression holds while it goes on evaluating, in bytes of memory.
//!
//! The values an expression reads are copies, and what it builds is made of copies: the operands
//! of an operator before the last, the variables of a `$let` and of a `$lookup`, what an
//! iteration walks and what it has built so far. A value held to 16 MiB of BSON can take a
//! gigabyte parsed (a document of one field takes half a kilobyte, and eight bytes of BSON), and a
//! request has room to name it hundreds of times. So what is in hand is counted **as the memory it
//! takes** ([`crate::budget`]), over the whole expression and every one it stands in, and drawn
//! from the node's memory for expressions ([`crate::budget::ExpressionMemory`]) that the request
//! put in force on the thread.
//!
//! # What is counted, and when
//!
//! - A [`Holding`] counts what one place in the evaluation holds until it is dropped.
//! - A value something has **built** ([`ArrayInHand`], [`DocInHand`]) is counted while it grows, and
//!   when it is done it stays counted, *handed over*, until the next expression is evaluated: the
//!   operator that takes it holds it by taking the count over, and has nothing to measure. A
//!   `$reduce` that builds an array would else walk it at every step.
//! - An operator that only looks at its operands, or takes a part of one, has no copy of what is in
//!   the document or in a variable ([`Expr::place`]), nor has an iteration of what it goes over.
//! - A value **read** from the document or a variable for anything else is a copy, measured when it
//!   is held. The last operand of an operator is not held, nor is the one operand of an operator
//!   that copies nothing: beside what is counted there is at most the document and one copy of a
//!   part of it.
//! - A variable of a `$let` that one place reads goes there when it is made, and is not kept.
//! - A scalar is not looked at.
//!
//! The first [`FREE_BYTES`] a thread holds are its own and ask nothing: an expression over
//! ordinary documents touches two numbers of the thread and no lock.

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::time::Instant;

use bson::{Bson, Document};
use kimmy_core::Result;

use super::sizes::Extent;
use super::{ArrayBudget, DocBudget, Expr, Scope};
use crate::budget::{BufferBudget, ExpressionMemory, Lease, POOL_WAIT_DEFAULT, in_hand_bytes};

/// What a thread may hold that is not drawn from the node's memory for expressions, and the step
/// it is drawn in: asking for less costs more than the memory is worth. There is a thread for each
/// processor. A limit under sixteen times this has a sixteenth of itself.
const FREE_BYTES: usize = 1024 * 1024;

/// How much a builder grows before it is counted again.
const GROWTH_STEP: usize = 16 * 1024;

thread_local! {
    /// What every [`Holding`] of the thread holds. An expression is evaluated on one thread.
    static HELD: Cell<usize> = const { Cell::new(0) };
    /// What was built and is not held yet.
    static HANDED: Cell<Handed> = const { Cell::new(Handed::NOTHING) };
    /// Up to how many bytes in hand nothing has to be asked for.
    static COVERED: Cell<usize> = const { Cell::new(0) };
    /// Where the rest is drawn from.
    static ACCOUNT: RefCell<Account> = const { RefCell::new(Account::NONE) };
    /// The value a loop goes round with, and what it takes: a copy of it takes as much.
    static CARRIED: Cell<Handed> = const { Cell::new(Handed::NOTHING) };
    /// Whether the thread must not wait for memory ([`NoWait`]).
    static NO_WAIT: Cell<bool> = const { Cell::new(false) };
}

struct Account {
    memory: Option<ExpressionMemory>,
    budget: Option<BufferBudget>,
    lease: Option<Lease>,
}

impl Account {
    const NONE: Self = Account { memory: None, budget: None, lease: None };
}

/// Until when an expression waits for memory the others have. A thread may hold memory of the
/// aggregations while it does, and one of theirs memory of this: so never for the whole of a
/// request's time, only as long as a request without a deadline waits for a pool.
fn memory_wait() -> Instant {
    let now = Instant::now();
    if NO_WAIT.get() { now } else { now + POOL_WAIT_DEFAULT }
}

/// One value, known by where its elements are, and the bytes it takes. The place and the length
/// name it as long as it lives: another value can only have the place once this one is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Handed {
    place: usize,
    len: usize,
    bytes: usize,
}

impl Handed {
    const NOTHING: Self = Handed { place: 0, len: 0, bytes: 0 };

    fn new(value: &Bson, bytes: usize) -> Self {
        let (place, len) = place_of(value);
        Handed { place, len, bytes }
    }

    fn is(&self, value: &Bson) -> bool {
        self.place != 0 && (self.place, self.len) == place_of(value)
    }
}

/// Where the elements of an array or a document are, and how many. `0` for anything else, and for
/// one that is empty: those are measured, which takes a step.
fn place_of(value: &Bson) -> (usize, usize) {
    match value {
        Bson::Array(items) if !items.is_empty() => (items.as_ptr() as usize, items.len()),
        Bson::Document(doc) => place_of_document(doc),
        _ => (0, 0),
    }
}

fn place_of_document(doc: &Document) -> (usize, usize) {
    match doc.iter().next() {
        Some((name, _)) => (std::ptr::from_ref(name) as usize, doc.len()),
        None => (0, 0),
    }
}

/// What is at `place` goes into something that counts it from here on.
#[inline]
fn put_in(place: impl FnOnce() -> (usize, usize)) {
    let handed = HANDED.get();
    if handed.bytes != 0 && (handed.place, handed.len) == place() {
        HANDED.set(Handed::NOTHING);
    }
}

/// Count `held` and `handed` in place of what the thread had, or refuse and leave it.
#[inline]
fn count(held: usize, handed: Handed) -> Result<()> {
    let all = held.saturating_add(handed.bytes);
    if all > COVERED.get() {
        cover(all)?;
    }
    HELD.set(held);
    HANDED.set(handed);
    Ok(())
}

/// Draw what `all` bytes in hand need from the memory in force.
#[cold]
fn cover(all: usize) -> Result<()> {
    ACCOUNT.with_borrow_mut(|account| {
        let memory = account.memory.get_or_insert_with(ExpressionMemory::default);
        let free = free_of(memory);
        if all <= free {
            COVERED.set(free);
            return Ok(());
        }
        let need = all - free;
        // In whole steps, but not past a limit that what is needed is within.
        let want = need.next_multiple_of(free.max(1)).min(memory.limit().max(need));
        let budget = account.budget.get_or_insert_with(|| memory.budget());
        budget.wait_until(memory_wait());
        let lease = account.lease.get_or_insert_with(|| budget.lease("the values in hand"));
        let had = lease.bytes();
        if want > had
            && let Err(refused) = lease.charge(want - had)
        {
            lease.release(want - had);
            return Err(refused);
        }
        COVERED.set(free + want);
        Ok(())
    })
}

fn free_of(memory: &ExpressionMemory) -> usize {
    FREE_BYTES.min(memory.limit() / 16)
}

/// Less is in hand: give back what is not needed, once it is worth the asking.
#[inline]
fn settle() {
    let all = HELD.get().saturating_add(HANDED.get().bytes);
    if COVERED.get() > all.saturating_add(4 * FREE_BYTES) {
        give_back(all);
    }
}

#[cold]
fn give_back(all: usize) {
    ACCOUNT.with_borrow_mut(|account| {
        let (Some(memory), Some(lease)) = (&account.memory, &mut account.lease) else { return };
        let free = free_of(memory);
        let keep = all.saturating_sub(free).next_multiple_of(free.max(1));
        lease.release(lease.bytes().saturating_sub(keep));
        COVERED.set(free + lease.bytes());
    });
}

/// What was handed over is gone or has a place of its own: the next expression begins.
#[inline]
pub(super) fn next_expression() {
    if HANDED.get().bytes != 0 {
        HANDED.set(Handed::NOTHING);
        settle();
    }
}

/// The memory for expressions in force on this thread, until the guard drops.
///
/// Not `Send`, as [`kimmy_core::deadline::Deadline`] is not, and for the same reason: do not hold
/// one across an `.await`.
#[must_use = "the memory is out of force when the guard drops"]
pub struct ExpressionScope {
    entered: bool,
    here: std::marker::PhantomData<*const ()>,
}

impl ExpressionScope {
    /// Put `memory` in force, unless the thread has one already: a request that does a step of
    /// another (a leader that commits for others) goes on with its own.
    pub(crate) fn enter(memory: &ExpressionMemory) -> Self {
        let entered = ACCOUNT.with_borrow_mut(|account| {
            // The fallback of a thread without one, with nothing drawn from it, gives way.
            if account.memory.as_ref().is_some_and(|m| !m.is_fallback()) {
                return false;
            }
            *account = Account { memory: Some(memory.clone()), ..Account::NONE };
            true
        });
        if entered {
            HANDED.set(Handed::NOTHING);
            COVERED.set(0);
        }
        ExpressionScope { entered, here: std::marker::PhantomData }
    }
}

impl Drop for ExpressionScope {
    fn drop(&mut self) {
        if self.entered {
            HANDED.set(Handed::NOTHING);
            COVERED.set(0);
            let gone = ACCOUNT.replace(Account::NONE);
            drop(gone);
        }
    }
}

/// Until the guard drops, an expression evaluated on this thread that finds the memory taken is
/// refused at once and does not wait for it: for a thread that holds the writer of the node, which
/// every other write waits for, or that serves other tasks.
#[must_use = "the thread may wait again when the guard drops"]
pub struct NoWait {
    before: bool,
    here: std::marker::PhantomData<*const ()>,
}

impl NoWait {
    /// From now on.
    pub fn now() -> Self {
        NoWait { before: NO_WAIT.replace(true), here: std::marker::PhantomData }
    }
}

impl Drop for NoWait {
    fn drop(&mut self) {
        NO_WAIT.set(self.before);
    }
}

/// What one place in an evaluation holds, counted until this is dropped.
#[derive(Debug, Default)]
pub struct Holding {
    bytes: usize,
    /// It is given back to the thread that counted it.
    here: std::marker::PhantomData<*const ()>,
}

impl Holding {
    /// Count `value`, which was evaluated last and stays in hand while something else is.
    pub fn hold(&mut self, value: &Bson) -> Result<()> {
        if is_flat(value) {
            return Ok(());
        }
        let handed = HANDED.get();
        if handed.is(value) {
            // Counted already, and now it is ours.
            self.bytes = self.bytes.saturating_add(handed.bytes);
            HELD.set(HELD.get().saturating_add(handed.bytes));
            HANDED.set(Handed::NOTHING);
            return Ok(());
        }
        self.hold_to(self.bytes.saturating_add(measure(value)))
    }

    /// Count the elements of an array that is walked while each is asked something.
    pub(crate) fn hold_all(&mut self, items: &[Bson]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let handed = HANDED.get();
        if (handed.place, handed.len) == (items.as_ptr() as usize, items.len()) {
            self.bytes = self.bytes.saturating_add(handed.bytes);
            HELD.set(HELD.get().saturating_add(handed.bytes));
            HANDED.set(Handed::NOTHING);
            return Ok(());
        }
        #[cfg(test)]
        MEASURED.set(MEASURED.get() + 1);
        self.hold_more(crate::budget::in_hand_array_bytes(items))
    }

    /// Count values that were not evaluated but read, and are kept.
    pub fn hold_read(&mut self, values: &[Bson]) -> Result<()> {
        if values.iter().all(is_flat) {
            return Ok(());
        }
        self.hold_more(crate::budget::in_hand_array_bytes(values))
    }

    /// Count `bytes` in all, for a builder that has them measured already.
    pub(crate) fn hold_to(&mut self, bytes: usize) -> Result<()> {
        let held = HELD.get().saturating_sub(self.bytes).saturating_add(bytes);
        if bytes >= self.bytes {
            count(held, HANDED.get())?;
        } else {
            HELD.set(held);
            settle();
        }
        self.bytes = bytes;
        Ok(())
    }

    /// Count `bytes` more.
    pub(crate) fn hold_more(&mut self, bytes: usize) -> Result<()> {
        self.hold_to(self.bytes.saturating_add(bytes))
    }

    /// The bytes this counts.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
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
        if self.bytes != 0 {
            HELD.set(HELD.get().saturating_sub(self.bytes));
            settle();
        }
    }
}

fn measure(value: &Bson) -> usize {
    #[cfg(test)]
    if place_of(value).0 != 0 {
        MEASURED.set(MEASURED.get() + 1);
    }
    in_hand_bytes(value)
}

/// `value` is done and goes to whoever asked for it: it stays counted, for `bytes`, until it is
/// held or the next expression begins. `building` counted it until now.
fn hand_over(value: Bson, bytes: usize, building: Holding) -> Result<Bson> {
    let held = HELD.get().saturating_sub(building.bytes);
    count(held, Handed::new(&value, bytes))?;
    std::mem::forget(building);
    Ok(value)
}

/// A copy of `value`, the variable `$$name` as a whole. What a loop carries round is known and is
/// not measured again.
pub(super) fn copy_of(value: &Bson) -> Result<Bson> {
    let carried = CARRIED.get();
    if carried.is(value) {
        count(HELD.get(), Handed { place: 0, len: 0, bytes: carried.bytes })?;
        let copy = value.clone();
        HANDED.set(Handed::new(&copy, carried.bytes));
        return Ok(copy);
    }
    Ok(value.clone())
}

/// The value a loop carries from one step to the next, while a step runs.
pub(super) struct Carried {
    before: Handed,
    _held: Holding,
}

impl Carried {
    /// Count `value` for the length of a step.
    pub(super) fn hold(value: &Bson) -> Result<Self> {
        let mut held = Holding::default();
        held.hold(value)?;
        let before = CARRIED.replace(Handed::new(value, held.bytes()));
        Ok(Carried { before, _held: held })
    }
}

impl Drop for Carried {
    fn drop(&mut self) {
        CARRIED.set(self.before);
    }
}

/// An array in the making: held to the size of a document as BSON, and counted to what is in
/// hand as it grows.
pub(crate) struct ArrayInHand {
    budget: ArrayBudget,
    held: Holding,
}

impl ArrayInHand {
    /// The array `what` builds, within `max` bytes of BSON.
    pub(crate) fn new(what: &'static str, max: usize) -> Self {
        Self { budget: ArrayBudget::new(what, max), held: Holding::default() }
    }

    /// The array `what` builds of what is in `fields`, which it takes over.
    pub(crate) fn of_fields(what: &'static str, max: usize, fields: &Document) -> Self {
        put_in(|| place_of_document(fields));
        Self::new(what, max)
    }

    /// Count `value` as the next element.
    #[inline]
    pub(crate) fn add(&mut self, value: &Bson) -> Result<()> {
        put_in(|| place_of(value));
        self.add_extent(super::extent(value))
    }

    /// [`Self::add`] for an element whose extent is known.
    pub(crate) fn add_extent(&mut self, element: Extent) -> Result<()> {
        self.budget.add_extent_held(element, element.held())?;
        self.grown()
    }

    /// Count a text of `len` bytes as the next element.
    pub(crate) fn add_text(&mut self, len: usize) -> Result<()> {
        self.add_extent(Extent::text(len))
    }

    #[inline]
    fn grown(&mut self) -> Result<()> {
        let bytes = self.budget.held();
        if bytes > self.held.bytes().saturating_add(GROWTH_STEP) {
            self.held.hold_to(bytes)?;
        }
        Ok(())
    }

    /// The array is `items`.
    pub(crate) fn done(self, items: Vec<Bson>) -> Result<Bson> {
        // What an array that grew by doubling has room for beyond its elements.
        let spare = (items.capacity() - items.len()) * std::mem::size_of::<Bson>();
        hand_over(Bson::Array(items), self.budget.held().saturating_add(spare), self.held)
    }
}

/// A document in the making, as [`ArrayInHand`].
pub(crate) struct DocInHand {
    budget: DocBudget,
    held: Holding,
    /// Those of the document it was made of, which is judged when a field is put into it.
    levels: usize,
}

impl DocInHand {
    /// The document `what` builds, within `max` bytes of BSON.
    pub(crate) fn new(what: &'static str, max: usize) -> Self {
        Self { budget: DocBudget::new(what, max), held: Holding::default(), levels: 0 }
    }

    /// The document `doc`, which `what` puts a field into, within `max` bytes of BSON, or takes
    /// one out of, whatever `doc` has.
    pub(crate) fn of(what: &'static str, max: usize, doc: &Document) -> Result<Self> {
        let (budget, levels) = DocBudget::of_document(what, max, doc);
        let mut this = Self { budget, held: Holding::default(), levels };
        put_in(|| place_of_document(doc));
        this.grown()?;
        Ok(this)
    }

    /// [`Self::of`] an operand of the operator, which `operands` counts until now, and that is
    /// judged as if each of its fields had been put in.
    pub(crate) fn of_operand(
        what: &'static str,
        max: usize,
        doc: &Document,
        operands: &mut Holding,
    ) -> Result<Self> {
        let (budget, levels) = DocBudget::of_document(what, max, doc);
        budget.fits(levels)?;
        operands.hold_to(operands.bytes().saturating_sub(budget.in_hand()))?;
        let mut this = Self { budget, held: Holding::default(), levels };
        put_in(|| place_of_document(doc));
        this.grown()?;
        Ok(this)
    }

    /// Count the field `key` with `value`, which the document of `len` fields does not have yet.
    pub(crate) fn add(&mut self, len: usize, key: &str, value: &Bson) -> Result<()> {
        put_in(|| place_of(value));
        self.budget.set_held(len, key, None, value)?;
        self.grown()
    }

    /// Count the field `key` of `doc` set to `value`, before it is.
    pub(crate) fn set(&mut self, doc: &Document, key: &str, value: &Bson) -> Result<()> {
        self.budget.fits(self.levels)?;
        self.budget.set_held(doc.len(), key, doc.get(key), value)?;
        self.grown()
    }

    #[inline]
    fn grown(&mut self) -> Result<()> {
        let bytes = self.budget.in_hand();
        if bytes > self.held.bytes().saturating_add(GROWTH_STEP) {
            self.held.hold_to(bytes)?;
        }
        Ok(())
    }

    /// The document is `doc`.
    pub(crate) fn done(self, doc: Document) -> Result<Bson> {
        hand_over(Bson::Document(doc), self.budget.in_hand(), self.held)
    }
}

/// The value `make` makes, whose `bytes` are known and counted before it is.
pub(super) fn made(bytes: usize, make: impl FnOnce() -> Bson) -> Result<Bson> {
    let mut held = Holding::default();
    held.hold_to(bytes)?;
    hand_over(make(), bytes, held)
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

/// The operands of one operator, in order, and what they hold while it runs. Each is counted
/// while the ones after it are evaluated: the last is not, nor is any that only constants follow,
/// which are in the request, unless the operator makes something as large out of them (`copies`):
/// then all are, and as much again for what it makes.
pub(super) fn operands(
    exprs: &[Expr],
    scope: &Scope<'_>,
    copies: bool,
) -> Result<(Vec<Bson>, Holding)> {
    let last = exprs.iter().rposition(|e| !matches!(e, Expr::Literal(_))).unwrap_or(0);
    let mut held = Holding::default();
    let mut values = Vec::with_capacity(exprs.len());
    for (n, expr) in exprs.iter().enumerate() {
        let value = expr.eval_in(scope)?;
        if n < last || copies {
            held.hold(&value)?;
        }
        values.push(value);
    }
    if copies {
        held.hold_more(held.bytes())?;
    }
    Ok((values, held))
}

/// The operands of one operator that only looks at them, or takes a part of one: each where it is
/// ([`Expr::place`]), or made for it, and then counted while the ones after it are read, the last
/// one too if they stay in hand while something is made of them (`all`).
pub(super) fn read_operands<'s>(
    exprs: &'s [Expr],
    scope: &'s Scope<'_>,
    all: bool,
) -> Result<(Vec<Cow<'s, Bson>>, Holding)> {
    let mut held = Holding::default();
    let mut values = Vec::with_capacity(exprs.len());
    for (n, expr) in exprs.iter().enumerate() {
        if let Some(value) = expr.place(scope)? {
            values.push(Cow::Borrowed(value));
            continue;
        }
        let value = expr.eval_in(scope)?;
        if all || exprs[n + 1..].iter().any(|e| !matches!(e, Expr::Literal(_))) {
            held.hold(&value)?;
        }
        values.push(Cow::Owned(value));
    }
    Ok((values, held))
}

/// How many arrays and documents this thread has walked to hold them.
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
pub(crate) fn held() -> usize {
    HELD.get()
}
