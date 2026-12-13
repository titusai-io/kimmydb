//! The rows of the swapped name that stand ahead of the change to the stored form: the pins, each the differences measured today
//! between the members, the function and the joiners at the end of a world, held until its change lands; and the guards, which
//! are green and must stay so. The ties are two events at one `Hlc`, hand-stamped by the way the nodes sort.
//!
//! A pin lists what differs ("name, member, column"). While its key is not lifted the differences must equal the list; once it is
//! lifted there must be none, and the commit that lifts it deletes the list.

use super::*;

/// What differs at the end of `world`, as lines "name member column" over the two joiners (from A, and from B).
fn end_differences(world: &mut World) -> BTreeSet<String> {
    assert!(world.cluster.quiesce(Route::Entries).unwrap(), "premise: the members quiesce");
    world.assert_level();
    let mut found = BTreeSet::new();
    for source in [HOLDER, CREATOR] {
        let joiner = world.joined(source);
        let run = quiet(&mut world.cluster, &world.ledger, &joiner, Route::Entries)
            .unwrap_or_else(|e| panic!("at the end: {e}"));
        for (name, want, views) in &run.names {
            for d in compare(want, views) {
                found.insert(format!("{name} {} {:?}", member_letter(d.member), d.column));
            }
            for line in rows_missing(name, want, views) {
                found.insert(line);
            }
        }
    }
    found
}

/// The pin: today `pinned` is what differs; once `key` is lifted nothing does.
fn assert_pinned(what: &str, key: Key, found: &BTreeSet<String>, pinned: &[&str]) {
    let want: BTreeSet<String> = if key.lifted(LANDED, CONVERTED) {
        BTreeSet::new()
    } else {
        pinned.iter().map(|line| (*line).to_string()).collect()
    };
    assert_eq!(found, &want, "{what}");
}

/// The key of the pins that wait for the seed's deletion.
const NO_SEED: Key = Key::on(Lifts::All(&[Change::NoSeed]));

/// A drop of `orders` by B, a stage above it, and a valid binding of the stage, spread to every member.
fn drop_stage_bind() -> (World, OplogEntry, OplogEntry, OplogEntry) {
    let mut world = World::new();
    let dropped = world.made("B.drop(orders)@130");
    let stage = world.stage(140);
    let bind = world.bind(150, &stage);
    world.spread();
    world.steps("A<-B entries; C<-A entries");
    (world, dropped, stage, bind)
}

/// A binding of `stage` by member `m`, stamped at `t` with no check that it is valid: one above the stage's deadline is not, and the
/// function names it invalid ([`World::bind_by`] asserts it is in effect).
fn refused_bind_by(world: &mut World, m: usize, t: u32, stage: &OplogEntry) -> OplogEntry {
    let stamp = Stamp::new(
        Hlc::new(world.cluster.base + u64::from(t), 0),
        stage.stamp.node,
        stage.stamp.epoch,
    );
    let body = CollectionBind { db: DB.into(), name: "orders".into(), physical: STAGE.into() };
    let entry = OplogEntry {
        stamp,
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(DB, "orders"),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&body).unwrap()),
        meta: None,
    };
    let appended = world.does(m, |b| {
        deliver(b, &entry)?;
        b.advance_clock_past(&entry.stamp);
        Ok(())
    });
    assert_eq!(the_one(appended, OpKind::BindCollection).stamp, stamp, "premise");
    entry
}

/// The creation of a name by its own author while another member swaps it, and the drop below it.
fn drop_stage_bind_and_a_creation_above() -> World {
    let mut world = World::new();
    world.made("A.drop(orders)@125");
    world.made("A.create(orders)@160");
    let dropped = world.made("B.drop(orders)@130");
    let stage = world.stage(140);
    let bind = world.bind(150, &stage);
    assert!(dropped.stamp < stage.stamp && stage.stamp < bind.stamp, "premise: D, S, B in order");
    world
}

/// **EQ-derived (M3).** Two members drop the name, each meeting the other's drop after its own, then a stage above both is bound: the
/// members meet the two drops in different orders, so what their raw marks and facts hold differs (the first drop met), and what ended the
/// id, derived (the newest of what each holds), does not. No member may differ in [`Column::Ended`], whichever of the seed's lines are
/// still pinned: a view built on the raw marks or the raw facts reports one at once.
#[test]
fn two_drops_met_in_different_orders_end_the_name_alike_for_every_member() {
    let mut world = World::new();
    let first = world.made("A.drop(orders)@125");
    let second = world.made("B.drop(orders)@130");
    let stage = world.stage(140);
    let bind = world.bind(150, &stage);
    assert!(
        first.stamp < second.stamp && second.stamp < stage.stamp && stage.stamp < bind.stamp,
        "premise: D1, D2, S, B in order"
    );
    let found = end_differences(&mut world);
    // every member, the joiner by a page included: the readers of a floor ask the register's mark first, so a member that holds the drop as
    // a fact and one that took it by a page answer alike
    let ended: Vec<&String> = found.iter().filter(|line| line.ends_with(" Ended")).collect();
    assert!(
        ended.is_empty(),
        "what ended the name differs among the members: {ended:?} (all: {found:?})"
    );
}

const REGISTER_AND_SUPERSEDED: [&str; 8] = [
    "orders A Register",
    "orders A Superseded",
    "orders B Register",
    "orders B Superseded",
    "orders C Register",
    "orders C Superseded",
    "orders J Register",
    "orders J Superseded",
];

/// The seed puts the drop into the register of a member that holds the drop and a binding of a stage made above it; the function holds
/// the binding alone (F1-8's control world).
#[test]
fn pin_a_valid_binding_of_a_stage_above_a_drop_of_a_gone_name() {
    let (mut world, dropped, stage, bind) = drop_stage_bind();
    assert!(dropped.stamp < stage.stamp && stage.stamp < bind.stamp, "premise: D, S, B in order");
    let found = end_differences(&mut world);
    assert_pinned("a stage above the drop, bound", NO_SEED, &found, &REGISTER_AND_SUPERSEDED);
}

/// A stage above the RECEIVER's drop, the binding to both members.
#[test]
fn pin_a_stage_above_the_receivers_drop_with_the_binding_to_both() {
    let mut world = World::new();
    let dropped = world.made("C.drop(orders)@130");
    let stage = world.stage(140);
    world.bind(150, &stage);
    assert!(dropped.stamp < stage.stamp, "premise: the stage is above the receiver's drop");
    world.steps("A<-B entries; C<-B entries; A<-C entries; B<-C entries");
    let found = end_differences(&mut world);
    assert_pinned("a stage above the receiver's drop", NO_SEED, &found, &REGISTER_AND_SUPERSEDED);
}

/// The sender's older life, the member's drop, a stage and its binding, taken by a whole page.
#[test]
fn pin_the_same_world_taken_by_a_whole_page() {
    let mut world = World::new();
    world.made("B.drop(orders)@130");
    let stage = world.stage(140);
    world.bind(150, &stage);
    world.paged(THIRD, HOLDER, None);
    world.steps("C<-B entries");
    let found = end_differences(&mut world);
    assert_pinned(
        "by a whole page",
        Key::on(Lifts::All(&[Change::NoSeed, Change::DropRule])),
        &found,
        &REGISTER_AND_SUPERSEDED,
    );
}

/// A creation above the swap, by a member that had dropped and made the name again without hearing of the swap, arriving last at C.
#[test]
fn pin_a_creation_above_the_swap_that_arrives_last() {
    let mut world = World::new();
    world.made("A.drop(orders)@125");
    world.made("A.create(orders)@160");
    let dropped = world.made("B.drop(orders)@130");
    let stage = world.stage(140);
    let bind = world.bind(150, &stage);
    assert!(dropped.stamp < stage.stamp && stage.stamp < bind.stamp, "premise: D, S, B in order");
    world.steps("C<-B entries; C<-A entries");
    let found = end_differences(&mut world);
    assert_pinned(
        "a creation arriving last",
        Key::on(Lifts::All(&[Change::NoSeed, Change::CreationArm])),
        &found,
        &[
            "orders B Identity",
            "orders B Register",
            "orders B Superseded",
            "orders C Identity",
            "orders C Register",
            "orders C Superseded",
            "orders J Presence",
            "orders J Register",
            "orders J Superseded",
        ],
    );
}

/// The database drop key: the pins that wait for the database drop's arrival to be converted.
const DATABASE_DROP: Key = Key { lifts: Lifts::All(&[]), kinds: &[Kind::DatabaseDrop] };

/// A database drop with a stage below it and a creation above it: measured, and every member differs from the function in what
/// the name serves and in the register.
#[test]
fn pin_a_database_drop_with_a_stage_below_and_a_creation_above() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.spread();
    let dropped = world.made_all("A.dropdb@140");
    let created = world.made("A.create(orders)@160");
    assert!(stage.stamp < dropped[0].stamp && dropped[0].stamp < created.stamp, "premise: S, D, C");
    let found = end_differences(&mut world);
    let mut pinned = Vec::new();
    for member in ["A", "B", "C", "J"] {
        for column in ["Identity", "Register", "Serves", "Superseded"] {
            pinned.push(format!("orders {member} {column}"));
        }
    }
    let pinned: Vec<&str> = pinned.iter().map(String::as_str).collect();
    assert_pinned("a database drop between a stage and a creation", DATABASE_DROP, &found, &pinned);
}

/// The dead binding: a binding the database drop ended. Every member holds the same register and differs from the function in the
/// same two columns. Storage keeps no event at the database drop's stamp for a bound stage; the function names one, which
/// [`as_stored`] maps to a logical drop.
#[test]
fn pin_a_binding_a_database_drop_ended() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.spread();
    world.made_all("A.dropdb@140");
    world.made("A.create(orders)@160");
    let found = end_differences(&mut world);
    assert_pinned("a dead binding", DATABASE_DROP, &found, &REGISTER_AND_SUPERSEDED);
}

/// The join's first race: a stage below two drops of the name arrives late at a joiner that joined after the second.
#[test]
fn pin_a_stage_below_two_drops_arriving_late_at_a_joiner() {
    let mut world = World::new();
    world.stage(120);
    world.made("A.drop(orders)@130");
    world.made("A.create(orders)@135");
    world.made("A.drop(orders)@140");
    let early = world.joined(HOLDER);
    world.steps("A<-B entries; C<-B entries; C<-A entries");
    let found = end_differences(&mut world);
    drop(early);
    assert_pinned(
        "a stage below two drops",
        Key::on(Lifts::All(&[Change::FirstRow])),
        &found,
        &[
            "orders A Register",
            "orders A Superseded",
            "orders J Ended",
            "orders J EndedShadow",
            "orders J Presence",
            "orders J Register",
            "orders J Superseded",
        ],
    );
}

// -- Guards, green today ------------------------------------------------------------------------------------------------------

/// A binding above the stage's deadline is invalid, and the function says so: the name stays served by the identity and no
/// register event is made. Every member, and a joiner from each end member, agree with the function.
#[test]
fn a_binding_above_the_deadline_changes_nothing_on_any_member() {
    let mut world = World::new();
    world.made("B.drop(orders)@130");
    let stage = world.stage(140);
    refused_bind_by(&mut world, CREATOR, 61_000, &stage);
    world.made("A.write(orders/1)@170");
    world.steps("A<-B entries; C<-B entries");
    assert_eq!(end_differences(&mut world), BTreeSet::new());
}

/// A touch at the plain floor's Hlc (a drop of a plain name and a write at the same Hlc by another member): the members agree.
#[test]
fn a_write_at_the_hlc_of_a_plain_drop_ends_alike_on_every_member() {
    let mut world = World::new();
    let dropped = world.made("A.drop(items)@130");
    let touched = world.made("B.write(items/2)@130");
    assert_eq!(dropped.stamp.hlc, touched.stamp.hlc, "premise: one Hlc");
    assert_eq!(end_differences(&mut world), BTreeSet::new());
}

/// A drop and a stage creation at one Hlc by two members: of the two assignments one sorts the stage above the drop, the other
/// below it. The stage above ends alike on every member; the stage below is a pin of today (the joiner after the release holds
/// no tombstone of the identity where one is wanted).
fn a_drop_and_a_stage_at_one_hlc(dropper: usize, stager: usize) -> (World, bool) {
    let mut world = World::new();
    world.cluster.clock(dropper, 130);
    let dropped = the_one(
        world.does(dropper, |e| {
            e.drop_collection(DB, "orders").map(drop).map_err(|x| err("drop", x))
        }),
        OpKind::DropCollection,
    );
    let stage = world.stage_by(stager, 130);
    assert_eq!(dropped.stamp.hlc, stage.stamp.hlc, "premise: one Hlc");
    world.spread();
    world.steps("A<-B entries; B<-A entries; C<-A entries; C<-B entries");
    let below = stage.stamp < dropped.stamp;
    (world, below)
}

#[test]
fn a_stage_sorting_above_a_drop_at_one_hlc_ends_alike_on_every_member() {
    let (mut world, below) = a_drop_and_a_stage_at_one_hlc(HOLDER, CREATOR);
    assert!(!below, "premise: the stage sorts above the drop");
    assert_eq!(end_differences(&mut world), BTreeSet::new());
}

#[test]
fn a_stage_sorting_below_a_drop_at_one_hlc_differs_today_only_in_the_joiners_presence() {
    let (mut world, below) = a_drop_and_a_stage_at_one_hlc(CREATOR, HOLDER);
    assert!(below, "premise: the stage sorts below the drop");
    let found = end_differences(&mut world);
    assert_pinned("a stage below a drop at one Hlc", PIN_P, &found, &["orders J Presence"]);
}

// -- The floor of a swapped name -------------------------------------------------------------------------------------------------

/// The three floor items of the identity of `orders` on member `m`: its own tombstone, the database's, and the later of the two.
fn floor_items(world: &World, m: usize) -> (Option<Stamp>, Option<Stamp>, Option<Stamp>) {
    let own = world.tombstone_on(m, "orders");
    let database = world.cluster.e(m).database_dropped_at(DB).unwrap();
    let effective = [own, database].into_iter().flatten().max();
    (own, database, effective)
}

/// A stage and its binding and no drop: the function names no floor.
fn stage_and_bind_with_no_drop() -> (World, OplogEntry) {
    let mut world = World::new();
    let stage = world.stage(120);
    let bind = world.bind(130, &stage);
    world.spread();
    assert!(world.cluster.quiesce(Route::Entries).unwrap());
    (world, bind)
}

/// The function's floor of a swapped name that no drop ended is none. Today a member holds, as the identity's own tombstone, the
/// stamp of the burial the binding made, and so a floor. Ignored until the floor is stored apart from the burial mark.
#[test]
#[ignore = "the floor of a swapped name stored apart from the identity's burial mark"]
fn f2_every_member_holds_the_floor_the_function_names_for_a_swapped_name() {
    let (world, _bind) = stage_and_bind_with_no_drop();
    let want = world.ledger.expected("orders");
    assert_eq!(want.answer.floor, None, "premise: no drop, no floor");
    for m in 0..3 {
        let (own, database, effective) = floor_items(&world, m);
        assert_eq!(
            effective,
            want.answer.floor,
            "{}: own {own:?}, database {database:?}",
            member_letter(m)
        );
    }
}

/// Today's three floor items of that world: the identity's own tombstone is the binding's stamp on every member, and the database
/// holds none. And where a drop came first the tombstone is the drop's, which is the function's floor.
#[test]
fn the_three_floor_items_of_a_swapped_name_today() {
    let (world, bind) = stage_and_bind_with_no_drop();
    for m in 0..3 {
        assert_eq!(
            floor_items(&world, m),
            (Some(bind.stamp), None, Some(bind.stamp)),
            "{}: the identity's tombstone is the binding's stamp",
            member_letter(m)
        );
    }
    let (mut world, dropped, _stage, _bind) = drop_stage_bind();
    assert!(world.cluster.quiesce(Route::Entries).unwrap());
    let want = world.ledger.expected("orders");
    assert_eq!(want.answer.floor, Some(dropped.stamp), "premise: the function's floor is the drop");
    for m in 0..3 {
        assert_eq!(
            floor_items(&world, m),
            (Some(dropped.stamp), None, Some(dropped.stamp)),
            "{}: with a drop first, the tombstone stays the drop's",
            member_letter(m)
        );
    }
}

// -- The retention draw ----------------------------------------------------------------------------------------------------------

/// The schedules of the plain collection WITH garbage collection and age-out: the convergence model's `generate`, whole, on the
/// track that ages out.
fn retained_schedule(seed: u64) -> Vec<Op> {
    generate(seed, 8 + (seed % 5) as usize, Track::AgedOut)
}

/// A schedule that drops something and collects after it, so that the collection has a tombstone to take.
fn drops_then_collects(ops: &[Op]) -> bool {
    ops.iter().enumerate().any(|(i, op)| {
        matches!(op.step, Step::Drop { .. } | Step::DropDb { .. } | Step::Delete { .. })
            && ops[i + 1..]
                .iter()
                .any(|later| matches!(later.step, Step::AgeOut { .. } | Step::Gc { .. }))
    })
}

/// The first `count` seeds whose schedule drops and then collects.
fn retained_seeds(count: u64) -> Vec<u64> {
    (0..5000)
        .filter(|seed| drops_then_collects(&retained_schedule(*seed)))
        .take(count as usize)
        .collect()
}

fn collects(ops: &[Op]) -> bool {
    ops.iter().any(|op| matches!(op.step, Step::Gc { .. } | Step::AgeOut { .. }))
}

/// [`plain_run`], and what the garbage collections and age-outs of the schedule removed: oplog entries and tombstones.
fn retained_run(ops: &[Op], route: Route, from: usize) -> Res<(Quiet, usize, usize)> {
    let base = base();
    let mut cluster = Cluster::new(base);
    let mut ledger = Ledger::default();
    for (i, op) in ops.iter().enumerate() {
        cluster.step = i;
        ledger.step(&mut cluster, *op).map_err(|e| format!("step {i} ({op}): {e}"))?;
        cluster.finish_purges()?;
    }
    let (mut entries, mut tombstones) = (0, 0);
    for note in &cluster.notes {
        if let Some((_, rest)) = note.split_once("collected below ")
            && let Some((_, counts)) = rest.split_once(" (")
        {
            let mut words = counts.split_whitespace();
            entries += words.next().and_then(|n| n.parse::<usize>().ok()).unwrap_or(0);
            tombstones += words.nth(1).and_then(|n| n.parse::<usize>().ok()).unwrap_or(0);
        }
    }
    let joiner = Joiner::join(base, cluster.e(from))?;
    Ok((quiet(&mut cluster, &ledger, &joiner, route)?, entries, tombstones))
}

/// The seeds of the retention draw: fewer than the plain run's, each a run by both routes, with the model's own collections and
/// age-outs left in. `EQ_SEEDS` draws more.
const RETAINED_SEEDS: u64 = 24;

/// The generated run with garbage collection and age-out: every member agrees with the function and with the first member in every
/// column, after collections that removed oplog entries and tombstones. The draw is held to remove something: a run whose
/// collections found nothing to collect says nothing of retention.
#[test]
fn generated_schedules_with_garbage_collection_and_age_out_agree_in_every_column() {
    let count = env_u64("EQ_SEEDS", RETAINED_SEEDS);
    let (mut collecting, mut entries_removed, mut tombstones_removed, mut aged) = (0, 0, 0, 0);
    let mut failures = Vec::new();
    for seed in retained_seeds(count) {
        let ops = retained_schedule(seed);
        collecting += usize::from(collects(&ops));
        aged += usize::from(ops.iter().any(|op| matches!(op.step, Step::AgeOut { .. })));
        for route in [Route::Entries, Route::Pages] {
            match retained_run(&ops, route, (seed % 3) as usize) {
                Ok((run, entries, tombstones)) => {
                    entries_removed += entries;
                    tombstones_removed += tombstones;
                    for (name, want, views) in &run.names {
                        for d in compare(want, views) {
                            failures.push(format!(
                                "seed {seed} {route:?} {name} {} {:?}: {}\n    {}",
                                member_letter(d.member),
                                d.column,
                                d.detail,
                                show(&ops)
                            ));
                        }
                    }
                }
                Err(e) => failures.push(format!("seed {seed} {route:?}: {e}\n    {}", show(&ops))),
            }
        }
    }
    eprintln!(
        "retention draw: {count} seeds, {collecting} collect, {aged} age out; removed {entries_removed} oplog entries and {tombstones_removed} tombstones"
    );
    assert!(failures.is_empty(), "{} failure(s):\n{}", failures.len(), failures.join("\n"));
    assert!(collecting >= 3 && aged >= 3, "the draw collects and ages out: {collecting}, {aged}");
    assert!(
        entries_removed > 0 && tombstones_removed > 0,
        "the collections removed entries and tombstones: {entries_removed}, {tombstones_removed}"
    );
}

/// A swapped name through garbage collection and age-out: the same end differences as without them, no more.
#[test]
fn a_swapped_name_through_collection_and_age_out_differs_only_where_it_does_without() {
    let (mut world, _, _, _) = drop_stage_bind();
    for step in parse("A.gc; B.gc; C.gc; A.ageout; B.ageout") {
        world.cluster.apply(step).unwrap();
        world.cluster.finish_purges().unwrap();
    }
    let found = end_differences(&mut world);
    assert_pinned("through retention", NO_SEED, &found, &REGISTER_AND_SUPERSEDED);
}
