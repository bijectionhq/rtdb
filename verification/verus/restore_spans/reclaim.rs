//! Compose restore settlement with writer replacement and with recovery from
//! a checkpoint whose older log records are gone. A restore's evidence can be
//! rebuilt from nothing but its record, so a missing record is a proof failure.

use crate::chain::legal;
use crate::cursor;
use crate::coord::{DatabaseId, WriterEpoch};
use crate::ends::{FreshEnd, SettledEnd};
use crate::replay::Replayed;
use crate::visit::Visited;
use crate::restore_debt::{RestoreDebt, restore_debt};
use crate::settle::{Held, Row, behind, newest, publish, query, recorded, shows, upto};
use vstd::prelude::*;

verus! {

#[derive(Clone, Copy)]
enum Step {
    /// The next restore lands. `lived` says whether its writer also published it.
    Restore { lived: bool },
    /// The serving writer installs a checkpoint of everything it applied.
    Checkpoint,
    /// Records at or below `through` are asked to go, at any moment, by any holder of the seat.
    Reclaim { through: u64 },
    /// The same writer recovers. `installed` says whether its settled installation reached the log's end.
    Resume { installed: bool },
    /// Another writer takes the seat, from the checkpoint and the records that remain.
    Replace,
}

struct World {
    head: Option<Held>,
    log: Vec<Row>,
    floor: u64,
    image: Vec<Row>,
    covered: u64,
    end: u64,
    acknowledged: u64,
    epoch: u64,
    prefix_epoch: u64,
    serving: bool,
    rows: Ghost<Seq<Row>>,
}

/// The records above `floor` are exactly a suffix of the whole log.
spec fn above(rows: Seq<Row>, n: int, floor: u64) -> bool {
    &&& 0 <= n <= rows.len()
    &&& forall|i: int| 0 <= i < n ==> (#[trigger] rows[i]).slot <= floor
    &&& forall|i: int| n <= i < rows.len() ==> (#[trigger] rows[i]).slot > floor
}

impl World {
    spec fn gone(self) -> int { self.rows@.len() - self.log@.len() }

    #[verifier::opaque]
    spec fn sound(self) -> bool {
        let rows = self.rows@;
        &&& recorded(rows)
        &&& behind(self.head, rows)
        &&& above(rows, self.gone(), self.floor)
        &&& self.log@ == rows.skip(self.gone())
        &&& above(rows, self.image@.len() as int, self.covered)
        &&& self.image@ == rows.take(self.image@.len() as int)
        &&& self.floor <= self.covered <= self.acknowledged <= self.end < u64::MAX
        &&& rows.len() > 0 ==> rows.last().slot <= self.end
        &&& self.prefix_epoch <= self.epoch
        // The one record that is still needed is still there.
        &&& shows(self.head, rows) || self.gone() < rows.len()
        &&& self.serving ==> shows(self.head, rows) && self.acknowledged == self.end
    }
}

proof fn increasing(rows: Seq<Row>, i: int)
    requires recorded(rows), 0 <= i < rows.len() - 1,
    ensures rows[i].link.marker.0 < rows.last().link.marker.0,
    decreases rows.len(),
{
    newest(rows);
    let old = rows.drop_last();
    assert(old[i] == rows[i]);
    if i < old.len() - 1 { increasing(old, i); }
}

fn copied(rows: &Vec<Row>) -> (out: Vec<Row>)
    ensures out@ == rows@,
{
    let mut out = Vec::new();
    let mut i = 0;
    while i < rows.len()
        invariant i <= rows@.len(), out@ == rows@.take(i as int),
        decreases rows.len() - i,
    {
        out.push(rows[i]);
        i += 1;
        proof { assert(out@ =~= rows@.take(i as int)); }
    }
    proof { assert(out@ =~= rows@); }
    out
}

/// Open the checkpoint and replay the retained records above it.
fn recover(world: &World) -> (out: Vec<Row>)
    requires world.sound(),
    ensures out@ == world.rows@,
{
    hide(shows);
    hide(recorded);
    hide(behind);
    proof { reveal(World::sound); }
    let mut out = copied(&world.image);
    let ghost rows = world.rows@;
    let ghost n = world.image@.len() as int;
    let ghost gone = world.gone();
    proof {
        if n < gone { assert(rows[n].slot <= world.floor && rows[n].slot > world.covered); }
    }
    let mut i = 0;
    while i < world.log.len()
        invariant
            0 <= gone <= n <= rows.len(), gone + world.log@.len() == rows.len(), world.log@ == rows.skip(gone),
            above(rows, n, world.covered), i <= world.log@.len(),
            out@ == rows.take(if gone + i <= n { n } else { gone + i }),
        decreases world.log.len() - i,
    {
        proof { assert(world.log@[i as int] == rows[gone + i]); }
        if world.log[i].slot > world.covered {
            proof { if gone + i < n { assert(rows[gone + i].slot <= world.covered); } }
            out.push(world.log[i]);
            proof { assert(out@ =~= rows.take(gone + i + 1)); }
        } else {
            proof { if gone + i >= n { assert(rows[gone + i].slot > world.covered); } }
        }
        i += 1;
    }
    proof { assert(out@ =~= rows); }
    out
}

proof fn landed(old: Seq<Row>, row: Row, n: int, floor: u64)
    requires above(old, n, floor), floor < row.slot,
    ensures
        above(old.push(row), n, floor),
        old.push(row).skip(n) == old.skip(n).push(row),
        old.push(row).take(n) == old.take(n),
{
    let rows = old.push(row);
    assert(rows.skip(n) =~= old.skip(n).push(row));
    assert(rows.take(n) =~= old.take(n));
    assert forall|i: int| 0 <= i < n implies (#[trigger] rows[i]).slot <= floor by { assert(rows[i] == old[i]); }
    assert forall|i: int| n <= i < rows.len() implies (#[trigger] rows[i]).slot > floor by {
        if i < old.len() { assert(rows[i] == old[i]); }
    }
}

proof fn one_behind(head: Option<Held>, old: Seq<Row>, row: Row)
    requires shows(head, old),
    ensures behind(head, old.push(row)), old.push(row).drop_last() == old,
{
    assert(old.push(row).drop_last() =~= old);
}

proof fn settled_is_behind(head: Option<Held>, rows: Seq<Row>, lived: bool)
    requires if lived { shows(head, rows) } else { behind(head, rows) },
    ensures behind(head, rows),
{}

proof fn held_back(old: Seq<Row>, row: Row, n: int, floor: u64)
    requires above(old, n, floor),
    ensures 0 <= n < old.push(row).len(),
{}

fn debt(head: &Option<Held>, folded: &Vec<Row>) -> (out: RestoreDebt)
    requires recorded(folded@), behind(*head, folded@),
    ensures
        out is Settled <==> shows(*head, folded@),
        out is Newest <==> !shows(*head, folded@),
{
    let held = match head { Some(h) => Some(h.last.marker.0), None => None };
    let last = match folded.last() { Some(row) => Some((row.named, row.link.marker.0)), None => None };
    proof { if folded@.len() > 0 { newest(folded@); } }
    restore_debt(held, last)
}

/// Find the record of the restore at `marker` among those the log still has.
fn read(log: &Vec<Row>, marker: u64, Ghost(rows): Ghost<Seq<Row>>) -> (out: Row)
    requires
        recorded(rows), 0 < log@.len() <= rows.len(), log@ == rows.skip(rows.len() - log@.len()),
        marker == rows.last().link.marker.0,
    ensures out == rows.last(),
{
    hide(recorded);
    let ghost gone = rows.len() - log@.len();
    let mut i = 0;
    proof { assert(log@.last() == rows.last()); }
    while i < log.len()
        invariant_except_break
            forall|j: int| 0 <= j < i ==> (#[trigger] log@[j]).link.marker.0 != marker,
        invariant
            recorded(rows), 0 < log@.len() <= rows.len(), gone == rows.len() - log@.len(), log@ == rows.skip(gone),
            marker == rows.last().link.marker.0, i <= log@.len(), log@.last() == rows.last(),
        ensures i < log@.len(), log@[i as int].link.marker.0 == marker,
        decreases log.len() - i,
    {
        if log[i].link.marker.0 == marker { break; }
        i += 1;
        proof { if i == log@.len() { assert(log@[i - 1] == log@.last()); } }
    }
    proof {
        assert(log@[i as int] == rows[gone + i]);
        if gone + i < rows.len() - 1 { increasing(rows, gone + i); }
    }
    log[i]
}

/// Both a new writer and a recovering one do this before they serve.
fn settle(world: World, folded: &Vec<Row>) -> (out: World)
    requires world.sound(), folded@ == world.rows@,
    ensures
        out == (World { head: out.head, ..world }),
        out.sound(), shows(out.head, out.rows@),
{
    hide(shows);
    hide(above);
    proof { reveal(World::sound); }
    match debt(&world.head, folded) {
        RestoreDebt::Newest => {
            proof { assert(0 <= world.gone()) by { reveal(above); } }
            let row = read(&world.log, folded[folded.len() - 1].link.marker.0, Ghost(world.rows@));
            let head = publish(world.head, Ghost(world.rows@), row);
            World { head, ..world }
        }
        RestoreDebt::Settled | RestoreDebt::Diverged => world,
    }
}

/// The seat's owner asks to let records go. It compares its own fold with the head it observes.
fn reclaim(world: World, through: u64) -> (out: World)
    requires world.sound(),
    ensures out.sound(), out.rows == world.rows, out.serving == world.serving, out.end == world.end,
{
    hide(shows);
    hide(recorded);
    hide(behind);
    proof { reveal(World::sound); }
    let folded = recover(&world);
    if !matches!(debt(&world.head, &folded), RestoreDebt::Settled) { return world; }
    let limit = through.min(world.covered);
    if limit <= world.floor { return world; }
    release(world, limit)
}

/// Remove the records at or below `limit` for good.
fn release(world: World, limit: u64) -> (out: World)
    requires
        world.sound(), world.floor < limit,
        limit <= world.covered,
        shows(world.head, world.rows@),
    ensures out.sound(), out.rows == world.rows, out.serving == world.serving, out.end == world.end,
{
    hide(shows);
    hide(recorded);
    hide(behind);
    proof { reveal(World::sound); }
    let ghost rows = world.rows@;
    let ghost gone = world.gone();
    let mut log: Vec<Row> = Vec::new();
    let mut i = 0;
    let ghost mut kept = gone;
    while i < world.log.len()
        invariant
            recorded(rows), 0 <= gone, gone + world.log@.len() == rows.len(), world.log@ == rows.skip(gone),
            i <= world.log@.len(), gone <= kept <= gone + i,
            forall|j: int| 0 <= j < kept ==> (#[trigger] rows[j]).slot <= limit,
            forall|j: int| kept <= j < gone + i ==> (#[trigger] rows[j]).slot > limit,
            log@ == rows.subrange(kept, gone + i),
        decreases world.log.len() - i,
    {
        proof { assert(world.log@[i as int] == rows[gone + i]); }
        if world.log[i].slot > limit {
            log.push(world.log[i]);
            proof { assert(log@ =~= rows.subrange(kept, gone + i + 1)); }
        } else {
            proof {
                if kept < gone + i { ascending(rows, kept, gone + i); assert(rows[kept].slot > limit); }
                kept = gone + i + 1;
                assert(log@ =~= rows.subrange(kept, gone + i + 1));
            }
        }
        i += 1;
    }
    proof { assert(log@ =~= rows.skip(kept)); }
    World { log, floor: limit, ..world }
}

proof fn ascending(rows: Seq<Row>, i: int, j: int)
    requires recorded(rows), 0 <= i < j < rows.len(),
    ensures rows[i].slot < rows[j].slot,
    decreases j - i,
{
    if i < j - 1 { ascending(rows, i, j - 1); }
    assert(rows[j - 1].slot < rows[j].slot);
}

/// The restore's record is durable. Everything after that may be lost with its writer.
fn restore(world: World, row: Row, lived: bool) -> (out: World)
    requires
        world.sound(), world.serving, recorded(world.rows@.push(row)), world.end < row.slot < u64::MAX,
    ensures out.sound(), out.rows@ == world.rows@.push(row), out.end == row.slot, out.serving == lived,
{
    hide(shows);
    hide(recorded);
    hide(behind);
    hide(above);
    proof { reveal(World::sound); }
    let ghost old = world.rows@;
    let ghost rows = old.push(row);
    let ghost gone = world.gone();
    let World { head, log, floor, image, covered, end: _, acknowledged, epoch, prefix_epoch: _, serving: _, rows: _ } = world;
    let mut log = log;
    log.push(row);
    proof {
        landed(old, row, gone, floor);
        landed(old, row, image@.len() as int, covered);
        one_behind(head, old, row);
        assert(rows.last() == row);
        assert(rows.len() - log@.len() == gone);
    }
    let head = if lived { publish(head, Ghost(rows), row) } else { head };
    proof { settled_is_behind(head, rows, lived); held_back(old, row, gone, floor); }
    World {
        head, log, floor, image, covered, end: row.slot,
        acknowledged: if lived { row.slot } else { acknowledged },
        epoch, prefix_epoch: epoch, serving: lived, rows: Ghost(rows),
    }
}

/// The checkpoint may stand for the newest restore. Its records still go only through `reclaim`.
fn checkpoint(world: World) -> (out: World)
    requires world.sound(),
    ensures out.sound(), out.rows == world.rows, out.serving == world.serving, out.end == world.end,
{
    hide(shows);
    hide(recorded);
    hide(behind);
    hide(above);
    proof { reveal(World::sound); }
    if !world.serving { return world; }
    let image = recover(&world);
    proof {
        assert(image@ =~= world.rows@.take(image@.len() as int));
        applied(world.rows@, world.end);
    }
    let World { head, log, floor, image: _, covered: _, end, acknowledged, epoch, prefix_epoch, serving, rows } = world;
    World { head, log, floor, image, covered: end, end, acknowledged, epoch, prefix_epoch, serving, rows }
}

proof fn applied(rows: Seq<Row>, end: u64)
    requires recorded(rows), rows.len() > 0 ==> rows.last().slot <= end,
    ensures above(rows, rows.len() as int, end),
{
    assert forall|i: int| 0 <= i < rows.len() implies (#[trigger] rows[i]).slot <= end by {
        if i < rows.len() - 1 { ascending(rows, i, rows.len() - 1); }
    }
}

/// Visit every position of `database` above the checkpoint through the log's end, as the production replay does.
fn visit(world: &World, database: DatabaseId) -> (out: Replayed)
    requires world.sound(),
    ensures
        out.owner() == database, out.end() == world.end, out.cut() == world.covered, out.authority() <= world.epoch,
        out.retained() == world.floor + 1,
{
    hide(shows);
    hide(recorded);
    hide(behind);
    hide(above);
    proof { reveal(World::sound); }
    let opened = Visited::opened(database, world.covered, world.covered);
    assert(opened is Some);
    let mut visited = opened.unwrap();
    let mut at = world.covered;
    while at < world.end
        invariant
            world.covered <= at <= world.end, world.end < u64::MAX, world.prefix_epoch <= world.epoch,
            visited.owner() == database, visited.end() == at, visited.cut() == world.covered, visited.winner() is None,
            visited.authority() <= world.prefix_epoch,
        decreases world.end - at,
    {
        let next = visited.next(at + 1, world.prefix_epoch);
        assert(next is Some);
        visited = next.unwrap();
        at += 1;
    }
    let out = visited.replayed(world.end, world.floor + 1, None);
    assert(out is Some);
    out.unwrap()
}

/// The production guards never withdraw this writer, and it appends next above every durable restore.
fn resume(world: World, installed: bool) -> (out: World)
    requires world.sound(),
    ensures out.sound(), out.serving, out.rows == world.rows, out.end == world.end,
{
    hide(shows);
    hide(recorded);
    hide(behind);
    hide(above);
    proof { reveal(World::sound); }
    let (database, epoch) = (DatabaseId([0; 16]), WriterEpoch(world.epoch));
    let claim = cursor::claimed(epoch, Some(FreshEnd::answered(database, 0, epoch, world.end)), world.covered);
    assert(claim is Some);
    let Some(claim) = claim else { return world; };
    let kept = cursor::kept(claim, world.acknowledged, if installed { Some(SettledEnd::settled(database, 0, world.end)) } else { None });
    assert(kept is Ok);
    let Ok(kept) = kept else { return world; };
    let folded = recover(&world);
    let settled = settle(world, &folded);
    let serving = kept.serving(visit(&settled, database));
    assert(serving is Some);
    let Some(serving) = serving else { return settled; };
    let next = cursor::after(serving.head(), serving.head(), serving.head());
    assert(next matches Some((_, at)) && at == settled.end + 1);
    World { acknowledged: serving.head(), serving: true, ..settled }
}

fn replace(world: World) -> (out: World)
    requires world.sound(),
    ensures out.sound(), shows(out.head, out.rows@), out.serving, out.rows == world.rows, out.end == world.end,
{
    hide(shows);
    hide(recorded);
    hide(behind);
    proof { reveal(World::sound); }
    let folded = recover(&world);
    let settled = settle(world, &folded);
    World {
        acknowledged: settled.end, serving: true,
        epoch: if settled.epoch < u64::MAX { settled.epoch + 1 } else { settled.epoch },
        ..settled
    }
}

/// Run any schedule. The writer that finally serves shows exactly the restores that landed.
fn run(plan: &[Row], steps: &[Step]) -> (out: (Option<Held>, usize))
    requires recorded(plan@), plan@.len() > 0 ==> plan@.last().slot < u64::MAX,
    ensures out.1 <= plan@.len(), shows(out.0, plan@.take(out.1 as int)),
{
    hide(shows);
    hide(recorded);
    hide(behind);
    hide(above);
    let mut world = World {
        head: None, log: Vec::new(), floor: 0, image: Vec::new(), covered: 0, end: 0, acknowledged: 0,
        epoch: 1, prefix_epoch: 1, serving: true, rows: Ghost(Seq::empty()),
    };
    let mut done = 0;
    let mut i = 0;
    proof {
        assert(world.sound()) by {
            reveal(legal);
            reveal(World::sound);
            reveal(shows);
            reveal(recorded);
            reveal(behind);
            reveal(above);
            assert(world.log@ =~= Seq::<Row>::empty().skip(0));
            assert(world.image@ =~= Seq::<Row>::empty().take(0));
        }
        assert(plan@.take(0) =~= Seq::empty());
        upto(plan@, 0);
    }
    while i < steps.len()
        invariant
            recorded(plan@), plan@.len() > 0 ==> plan@.last().slot < u64::MAX,
            i <= steps@.len(), done <= plan@.len(),
            world.sound(), world.rows@ == plan@.take(done as int),
            world.end == if done == 0 { 0 } else { plan@[done - 1].slot },
        decreases steps.len() - i,
    {
        match steps[i] {
            Step::Restore { lived } => {
                if world.serving && done < plan.len() {
                    proof {
                        upto(plan@, done + 1);
                        assert(plan@.take(done + 1) =~= plan@.take(done as int).push(plan@[done as int]));
                        if done < plan@.len() - 1 { ascending(plan@, done as int, plan@.len() - 1); }
                        if done > 0 { ascending(plan@, done - 1, done as int); }
                        else { assert(plan@[0].slot > 0) by { reveal(recorded); } }
                    }
                    world = restore(world, plan[done], lived);
                    done += 1;
                }
            }
            Step::Checkpoint => { world = checkpoint(world); }
            Step::Reclaim { through } => { world = reclaim(world, through); }
            Step::Resume { installed } => { world = resume(world, installed); }
            Step::Replace => { world = replace(world); }
        }
        i += 1;
    }
    let last = replace(world);
    (last.head, done)
}

/// No schedule of crashes and reclamation changes which versions the head reports undone.
fn uninterrupted(plan: &[Row], steps: &[Step], position: u64)
    requires recorded(plan@), plan@.len() > 0 ==> plan@.last().slot < u64::MAX,
{
    let (head, done) = run(plan, steps);
    let mut calm: Vec<Step> = Vec::new();
    let ghost rows = plan@.take(done as int);
    let mut world: Option<Held> = None;
    let mut i = 0;
    proof { assert(plan@.take(0) =~= Seq::empty()); }
    while i < done
        invariant recorded(plan@), i <= done <= plan@.len(), shows(world, plan@.take(i as int)),
        decreases done - i,
    {
        proof {
            upto(plan@, i + 1);
            assert(plan@.take(i + 1).drop_last() =~= plan@.take(i as int));
        }
        world = publish(world, Ghost(plan@.take(i + 1)), plan[i]);
        i += 1;
    }
    match (&head, &world) {
        (Some(interrupted), Some(plain)) => {
            let a = query(interrupted, Ghost(rows), position);
            let b = query(plain, Ghost(rows), position);
            assert(a is Some == b is Some);
        }
        (None, None) => {}
        _ => { proof { assert(false); } }
    }
}

} // verus!
