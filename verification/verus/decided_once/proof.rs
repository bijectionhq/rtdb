#![feature(proc_macro_hygiene)]

extern crate self as rtdb_format;
extern crate self as rtdb_value;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_typed_model;
extern crate self as rtdb_domain;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../rust/crates/domain/src/retry_identity/ledger.rs"]
mod ledger;

#[path = "../../../rust/crates/domain/src/retry_identity/slot.rs"]
mod retry_identity;

#[path = "../../../rust/crates/value/src/id/place.rs"]
mod place;

mod id {
    pub use crate::place::Place;
}

#[path = "../../../rust/crates/format/src/event/operation.rs"]
mod event;

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/receipt.rs"]
mod receipt;

mod persisted {
    pub use crate::receipt::ReceiptVersion;
}

#[path = "../../../rust/crates/typed-model/src/judge/judge_step.rs"]
pub mod judge_step;

mod judge {
    pub use crate::judge_step;
}

#[path = "../../../rust/crates/tx/src/transact/receipts/retained.rs"]
mod retained;

#[path = "../../../rust/crates/fold-persisted/src/history/witness.rs"]
mod witness;

#[path = "../../../rust/crates/catalog/src/fork_cap.rs"]
mod fork_cap;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;

#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;

pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, line::{Lsn, Version}};
}

#[path = "../../../rust/crates/tx/src/system_time.rs"]
mod system_time;

#[path = "../../../rust/crates/tx/src/model/granted.rs"]
mod granted;

mod model {
    pub(crate) use crate::granted::RecordOrder;
}

#[path = "../../../rust/crates/tx/src/transact/held.rs"]
mod held;

#[path = "../../../rust/crates/tx/src/replay/quiet.rs"]
mod quiet;

#[path = "../../../rust/crates/tx/src/transact/row_step.rs"]
mod row_step;

mod link_projection;

use coord::{TimedCut, Version};
use fork_cap::ForkCap;
use ledger::RetryIdentity;
use held::{Held, Records};
use model::RecordOrder;
use place::Place;
use retained::Retained;
use row_step::RowStep;
use timestamp::Timestamp;
use vstd::prelude::*;
use witness::HeadWitness;

verus! {

// The directory of `RTDB.Core.DecidedOnce`, with its steps. `Run.sound` there proves that any run of them decides each
// slot once. Each function below runs the production decision and shows that its result is one of the steps.

/// What `retained::same_row` compares: a principal, its key and the place where the receipt is anchored. One key under two
/// anchors is two slots, and this area lets both be decided. In a cell, Control binds a key to one anchor before the writer
/// sees it (`ControlKeyBirths::bind`), and that is what makes the anchor a function of the key.
pub struct Slot {
    pub owner: Option<[u8; 32]>,
    pub key: Seq<u8>,
    pub anchor: Place,
}

pub open spec fn horizon(slot: Slot) -> Option<Timestamp> {
    ledger::deadline(slot.key)
}

pub struct State {
    pub next: nat,
    pub decided: spec_fn(nat) -> Option<Slot>,
    pub present: spec_fn(nat) -> bool,
    pub floor: Option<Timestamp>,
}

/// Whether the head still shows a receipt of `slot`.
pub open spec fn shows(s: State, slot: Slot) -> bool {
    exists|p: nat| #[trigger] (s.present)(p) && (s.decided)(p) == Some(slot)
}

/// `Step.decide`.
pub open spec fn decides(s: State, slot: Slot, t: State) -> bool {
    &&& !shows(s, slot)
    &&& !ledger::reached(horizon(slot), s.floor)
    &&& t == appended(s, slot)
}

pub open spec fn appended(s: State, slot: Slot) -> State {
    State {
        next: s.next + 1,
        decided: |p: nat| if p == s.next { Some(slot) } else { (s.decided)(p) },
        present: |p: nat| p == s.next || (s.present)(p),
        floor: s.floor,
    }
}

/// `Step.install`.
pub open spec fn installs(s: State, t: State) -> bool {
    &&& t.next == s.next && t.decided == s.decided
    &&& witness::covering(t.floor, s.floor)
    &&& forall|p: nat| #[trigger] (s.present)(p) && !(t.present)(p) && (s.decided)(p) is Some ==>
        dropped_lawfully(s, (s.decided)(p)->0)
}

pub open spec fn dropped_lawfully(s: State, slot: Slot) -> bool {
    exists|planned: Option<Timestamp>|
        #[trigger] ledger::reached(horizon(slot), planned) && witness::covering(s.floor, planned)
}

/// The row a lookup reads: empty, or a body or redaction written at `position`.
#[derive(Clone, Copy)]
struct Stored {
    occupied: bool,
    redacted: bool,
    opens: bool,
    undone: bool,
    position: u64,
    time: Timestamp,
}

fn row_at(same_cut: bool, row: Stored) -> (out: Result<Option<Retained<u64>>, u8>)
    ensures out == Ok::<Option<Retained<u64>>, u8>(None) <==> same_cut && !row.occupied,
{
    let lagging = || -> (error: u8) { 0 };
    let read = || -> (held: Result<Option<Retained<u64>>, u8>)
        ensures held == Ok::<Option<Retained<u64>>, u8>(None) <==> !row.occupied,
    {
        if !row.occupied {
            Ok(None)
        } else if row.redacted {
            Ok(Some(Retained::Redacted { position: row.position, system_time: row.time }))
        } else {
            Ok(Some(Retained::Body(row.position)))
        }
    };
    let open = |body: u64| -> (opened: Result<u64, u8>) { if row.opens { Ok(body) } else { Err(1) } };
    let undo = |body: &u64| -> (mark: (bool, u64, Timestamp)) { (row.undone, *body, row.time) };
    retained::selected_row(same_cut, lagging, read, open, undo)
}

/// `find_receipt_at` answers absence exactly where the slot may be decided. That the row it reads is occupied exactly
/// when the head shows a receipt of the slot is what the storage read owes (`receipt_visibility`).
fn lookup(key: &RetryIdentity, owner: Option<[u8; 32]>, anchor: Place, held: HeadWitness, same_cut: bool, row: Stored, s: Ghost<State>)
    -> (out: Result<Option<Retained<u64>>, u8>)
    requires
        key.valid(),
        held.0 == s@.floor,
        same_cut ==> row.occupied == shows(s@, Slot { owner, key: key.wire(), anchor }),
    ensures
        out == Ok::<Option<Retained<u64>>, u8>(None) ==>
            decides(s@, Slot { owner, key: key.wire(), anchor }, appended(s@, Slot { owner, key: key.wire(), anchor })),
        same_cut && !shows(s@, Slot { owner, key: key.wire(), anchor })
            && !ledger::reached(ledger::deadline(key.wire()), s@.floor)
            ==> out == Ok::<Option<Retained<u64>>, u8>(None),
{
    let read = || -> (held: Result<Option<Retained<u64>>, u8>)
        ensures held == Ok::<Option<Retained<u64>>, u8>(None) <==> same_cut && !row.occupied,
    {
        row_at(same_cut, row)
    };
    retained::above_floor(key.expired_horizon(held.0), read)
}

/// The rows of `rtdb$receipts`: the position that decided and the horizon column compaction reads.
type Row = (u64, Option<Timestamp>);

pub open spec fn shown(rows: Seq<Row>, p: nat) -> bool {
    exists|row: Row| #[trigger] rows.contains(row) && row.0 as nat == p
}

pub open spec fn holds(s: State, rows: Seq<Row>) -> bool {
    &&& forall|p: nat| #[trigger] (s.present)(p) <==> shown(rows, p)
    &&& forall|row: Row| #[trigger] rows.contains(row) ==>
        ((s.decided)(row.0 as nat) matches Some(slot) ==> row.1 == horizon(slot))
}

proof fn contains_push(rows: Seq<Row>, last: Row, row: Row)
    ensures rows.push(last).contains(row) <==> rows.contains(row) || row == last,
{
    let longer = rows.push(last);
    if longer.contains(row) {
        let i = choose|i: int| 0 <= i < longer.len() && longer[i] == row;
        if i < rows.len() { assert(rows[i] == row); }
    }
    if rows.contains(row) {
        let i = choose|i: int| 0 <= i < rows.len() && rows[i] == row;
        assert(longer[i] == row);
    }
    if row == last { assert(longer[rows.len() as int] == row); }
}

proof fn kept(rows: Seq<Row>, live: spec_fn(Row) -> bool, row: Row)
    ensures rows.filter(live).contains(row) <==> rows.contains(row) && live(row),
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(rows.filter(live) =~= rows);
    } else {
        let earlier = rows.drop_last();
        let last = rows.last();
        kept(earlier, live, row);
        assert(rows =~= earlier.push(last));
        earlier.lemma_filter_push(last, live);
        contains_push(earlier, last, row);
        contains_push(earlier.filter(live), last, row);
    }
}

/// Compaction planned at a bound the head covers is a lawful installation.
fn compact(rows: &mut Vec<Row>, planned: HeadWitness, s: Ghost<State>) -> (after: Ghost<State>)
    requires holds(s@, old(rows)@), witness::covering(s@.floor, planned.0),
    ensures installs(s@, after@), holds(after@, final(rows)@), after@.floor == s@.floor,
{
    let read = |row: &Row| -> (answer: Option<Timestamp>)
        ensures answer == row.1,
    {
        row.1
    };
    let ghost view = |row: Row| row.1;
    let ghost before = rows@;
    let ghost live = ledger::survives(view, planned.0);
    assert(ledger::column(read, view));
    ledger::retain_unexpired(rows, planned.0, read);
    let ghost t = State { present: |p: nat| shown(before.filter(live), p), ..s@ };
    proof {
        assert forall|row: Row| #[trigger] before.filter(live).contains(row) <==> before.contains(row) && live(row) by {
            kept(before, live, row);
        }
        assert forall|p: nat| #[trigger] (s@.present)(p) && !(t.present)(p) && (s@.decided)(p) is Some
            implies dropped_lawfully(s@, (s@.decided)(p)->0) by {
            assert(shown(before, p));
            let row = choose|row: Row| #[trigger] before.contains(row) && row.0 as nat == p;
            if live(row) {
                assert(before.filter(live).contains(row));
                assert(shown(before.filter(live), p));
                assert(false);
            }
            assert(ledger::reached(horizon((s@.decided)(p)->0), planned.0));
        }
    }
    Ghost(t)
}

/// Every head that takes another's place, by a fold, a restore, a rebase, a takeover or a reload, passes
/// `keeping_witness_of`, whatever bound it was built with.
fn replace(held: HeadWitness, built: HeadWitness, s: Ghost<State>) -> (out: (HeadWitness, Ghost<State>))
    requires held.0 == s@.floor,
    ensures installs(s@, out.1@), out.1@.floor == out.0.0, out.1@.present == s@.present,
{
    let mut next = built;
    if let Some(lo) = next.owes(held) { next.witness(lo); }
    (next, Ghost(State { floor: next.0, ..s@ }))
}

/// A reopened root holds the bound it was written with.
fn reopen(held: HeadWitness, s: Ghost<State>) -> (out: HeadWitness)
    requires held.0 == s@.floor,
    ensures out.0 == s@.floor,
{
    let word = held.persisted();
    let out = witness::reopened(word);
    assert(out.0 == held.0);
    out
}

/// A fork, an imported birth and a declared loss refuse every key their source refuses, so a receipt the source
/// compacted before the birth is not decided again by the child.
fn inherit(held: Option<Timestamp>, observed: Option<Timestamp>, key: &RetryIdentity)
    requires key.valid(),
{
    let child = witness::inherited_bound(held, observed);
    let source = key.expired(held);
    let now = key.expired(observed);
    let refused = key.expired(child);
    assert(refused == (source || now));
}

/// Each slot decided in the first `through` positions is shown or refused: what `Run.sound` keeps of a directory.
pub open spec fn remembers(s: State, through: nat) -> bool {
    forall|p: nat| p <= through && #[trigger] (s.decided)(p) is Some ==>
        (s.present)(p) || ledger::reached(horizon((s.decided)(p)->0), s.floor)
}

/// `t` is a birth's directory: the source's receipts through the cut, under a bound that covers the source's.
pub open spec fn copies(s: State, t: State, cut: nat) -> bool {
    &&& witness::covering(t.floor, s.floor)
    &&& forall|p: nat| p <= cut && #[trigger] (s.present)(p) ==> (t.present)(p) && (t.decided)(p) == (s.decided)(p)
}

/// No directory that remembers a slot decides it, whatever the slot's own horizon.
proof fn remembered_is_not_decided(s: State, through: nat, p: nat, next: State)
    requires remembers(s, through), p <= through, (s.decided)(p) is Some,
    ensures !decides(s, (s.decided)(p)->0, next),
{
    if (s.present)(p) { assert(shows(s, (s.decided)(p)->0)); }
}

/// A key its source decided at or below the cut is never decided again by the child: a fork, an imported replacement and
/// a declared loss each start from such a copy.
proof fn a_birth_decides_nothing_again(s: State, t: State, cut: nat, p: nat, next: State)
    requires remembers(s, cut), copies(s, t, cut), p <= cut, (s.decided)(p) is Some,
    ensures !decides(t, (s.decided)(p)->0, next),
{
    if (s.present)(p) {
        assert((t.present)(p) && (t.decided)(p) == Some((s.decided)(p)->0));
        assert(shows(t, (s.decided)(p)->0));
    }
}

/// An installation keeps what a directory remembers, so the same holds after a compaction.
proof fn an_installation_remembers(s: State, t: State, through: nat)
    requires remembers(s, through), installs(s, t),
    ensures remembers(t, through),
{
    assert forall|p: nat| p <= through && #[trigger] (t.decided)(p) is Some implies
        (t.present)(p) || ledger::reached(horizon((t.decided)(p)->0), t.floor) by {
        assert((s.decided)(p) == (t.decided)(p));
        if (s.present)(p) && !(t.present)(p) {
            assert(dropped_lawfully(s, (s.decided)(p)->0));
        }
    }
}

/// A receipt as a file holds it.
#[derive(Clone, Copy)]
struct Recorded {
    time: Timestamp,
    position: u64,
}

/// What a database reads of a receipt, or of a copy under a legal hold, in a file it inherits: the row, whole, exactly where
/// every birth over the file cut at or above it. `caps` are all its caps, and the answer does not depend on them: a restore
/// adds one there and hides no such row. A read and a merge both take the file's cap from `Lineage::file_cap`.
fn inherited(caps: &[ForkCap], births: &[ForkCap], capped_at: u64, row: Recorded, valid_at: Timestamp) -> (shown: bool)
    ensures shown == fork_cap::admitted(births@, births@.len() as int, capped_at, row.time, row.position),
{
    match ForkCap::of_file(caps, births, true, capped_at) {
        Some(cap) => {
            assert(cap.reaches(valid_at.0 as int));
            cap.includes(row.time, Some(row.position))
        }
        None => true,
    }
}

/// What `TransactState` reads of a head here: its cut and the bound it folded.
#[derive(Clone, Copy)]
struct Image {
    cut: TimedCut,
    witness: HeadWitness,
}

/// A log, by the slot that each of its positions decided. A control frame decides none.
pub type Log = spec_fn(nat) -> Option<Slot>;

spec fn cut_of() -> spec_fn(Image) -> TimedCut { |image: Image| image.cut }

/// `s` is the directory of a head at `image`, and `log` is the log that the head applied.
spec fn stands(s: State, image: Image, log: Log) -> bool {
    &&& s.floor == image.witness.0
    &&& s.next == image.cut.basis.version.0 + 1
    &&& remembers(s, image.cut.basis.version.0 as nat)
    &&& forall|p: nat| 0 < p <= image.cut.basis.version.0 ==> #[trigger] (s.decided)(p) == log(p)
}

/// The check at each write that the lost-reply theorem of Bijection asks for (`DecidedKeys.Judged`), at the end of a log
/// of `n` positions.
pub open spec fn judged(log: Log, n: nat, present: spec_fn(nat) -> bool, floor: Option<Timestamp>, slot: Slot) -> bool {
    &&& forall|p: nat| 0 < p <= n && #[trigger] log(p) is Some ==>
        present(p) || ledger::reached(horizon(log(p)->0), floor)
    &&& forall|p: nat| 0 < p <= n && #[trigger] log(p) is Some && present(p) ==> log(p)->0 != slot
    &&& !ledger::reached(horizon(slot), floor)
}

/// A judged slot is new to its log.
proof fn judged_is_unseen(log: Log, n: nat, present: spec_fn(nat) -> bool, floor: Option<Timestamp>, slot: Slot)
    requires judged(log, n, present, floor, slot),
    ensures forall|p: nat| 0 < p <= n ==> #[trigger] log(p) != Some(slot),
{
}

/// The head of `stands` satisfies the statement that the link area `decided_once` ties to `CommitStep.Remembers`. `due`
/// is the bound of that head.
proof fn a_head_that_stands_remembers_its_log(s: State, image: Image, log: Log, due: spec_fn(Slot) -> bool)
    requires
        stands(s, image, log),
        forall|slot: Slot| #[trigger] due(slot) == ledger::reached(horizon(slot), s.floor),
    ensures
        link_projection::remembers_log(log, due, s.present, image.cut.basis.version.0 as nat),
{
    assert forall|p: nat| 0 < p <= image.cut.basis.version.0 implies #[trigger] log(p) == (s.decided)(p) by {}
}

/// `judged` is the two linked statements together, which is `CommitStep.Judged` of one lookup.
proof fn judged_projects_to_the_link(
    log: Log, n: nat, present: spec_fn(nat) -> bool, floor: Option<Timestamp>, slot: Slot, due: spec_fn(Slot) -> bool,
)
    requires
        forall|held: Slot| #[trigger] due(held) == ledger::reached(horizon(held), floor),
    ensures
        judged(log, n, present, floor, slot) <==> link_projection::remembers_log(log, due, present, n)
            && link_projection::finds_nothing(log, due, present, n, slot),
{
    assert(due(slot) == ledger::reached(horizon(slot), floor));
}

/// `HeadState::keeping_witness_of`.
fn keeping(next: Image, held: &Image) -> (out: Image)
    ensures
        out.cut == next.cut,
        witness::covering(out.witness.0, held.witness.0),
        witness::covering(out.witness.0, next.witness.0),
{
    let mut kept = next;
    if let Some(lo) = kept.witness.owes(held.witness) { kept.witness.witness(lo); }
    kept
}

/// `TransactState::replace_head`: a control fold, a root installed, a restore or a rebuilt image. `next` shows the
/// receipts `present`, which its builder may drop only where compaction does.
fn takes_the_place(held: &Held<Image>, next: Image, s: Ghost<State>, log: Ghost<Log>, present: Ghost<spec_fn(nat) -> bool>)
    -> (out: Option<(Held<Image>, Ghost<State>)>)
    requires
        stands(s@, held.image(), log@),
        forall|p: nat| #[trigger] (s@.present)(p) && !(present@)(p) && (s@.decided)(p) is Some ==>
            dropped_lawfully(s@, (s@.decided)(p)->0),
    ensures
        out is None ==> next.cut != held.image().cut,
        out matches Some((head, t)) ==> installs(s@, t@) && stands(t@, head.image(), log@) && t@.present == present@,
{
    let cut = |image: &Image| -> (at: TimedCut) ensures at == image.cut { image.cut };
    let keep = |next: Image, held: &Image| -> (out: Image)
        ensures
            out.cut == next.cut,
            witness::covering(out.witness.0, held.witness.0),
            witness::covering(out.witness.0, next.witness.0),
    {
        keeping(next, held)
    };
    assert(held::reads(cut, cut_of()));
    let head = held.replaced(next, cut, keep);
    let Some(head) = head else { return None };
    let ghost t = State { present: present@, floor: head.image().witness.0, ..s@ };
    proof { an_installation_remembers(s@, t, held.image().cut.basis.version.0 as nat); }
    Some((head, Ghost(t)))
}

/// The directory after the record at `at`: it shows a new receipt where that record decided a slot. The bound may rise
/// with the witnesses its frame carries.
pub open spec fn applied(s: State, at: nat, slot: Option<Slot>, floor: Option<Timestamp>) -> State {
    State {
        next: at + 1,
        decided: |p: nat| if p == at { slot } else { (s.decided)(p) },
        present: |p: nat| (p == at && slot is Some) || (s.present)(p),
        floor,
    }
}

/// `Step.other` for each control position below `at`, then `Step.decide` or `Step.other`, then `Step.install` of the bound.
proof fn applied_is_a_run(s: State, at: nat, slot: Option<Slot>, floor: Option<Timestamp>)
    requires s.next <= at, witness::covering(floor, s.floor),
    ensures ({
        let before = State { next: at, ..s };
        match slot {
            Some(new) => !shows(s, new) && !ledger::reached(horizon(new), s.floor) ==>
                decides(before, new, appended(before, new)) && installs(appended(before, new), applied(s, at, slot, floor)),
            None => (s.decided)(at) is None ==> installs(State { next: at + 1, ..s }, applied(s, at, slot, floor)),
        }
    }),
{
    let before = State { next: at, ..s };
    if let Some(new) = slot {
        if shows(before, new) {
            let p = choose|p: nat| #[trigger] (before.present)(p) && (before.decided)(p) == Some(new);
            assert((s.present)(p) && (s.decided)(p) == Some(new));
        }
        assert(appended(before, new).decided =~= applied(s, at, slot, floor).decided);
    } else if (s.decided)(at) is None {
        assert(applied(s, at, slot, floor).decided =~= s.decided);
    }
}

/// `TransactState::install_head` for one record: replay, the adoption of a decision and each frame of a group. Between
/// the head and the record lie only control frames.
fn applies_a_record(held: &Held<Image>, order: &RecordOrder, next: Image, s: Ghost<State>, log: Ghost<Log>)
    -> (out: Option<(Held<Image>, Ghost<State>)>)
    requires
        stands(s@, held.image(), log@),
        witness::covering(next.witness.0, s@.floor),
        forall|p: nat| held.image().cut.basis.version.0 < p < order.pair().1.basis.version.0 ==> #[trigger] (log@)(p) is None,
        forall|p: nat| held.image().cut.basis.version.0 < p ==> #[trigger] (s@.decided)(p) is None,
    ensures
        out is None ==> order.pair() != (held.image().cut, next.cut),
        out matches Some((head, t)) ==> ({
            let at = next.cut.basis.version.0 as nat;
            &&& s@.next <= at
            &&& t@ == applied(s@, at, (log@)(at), head.image().witness.0)
            &&& stands(t@, head.image(), log@)
            &&& forall|p: nat| at < p ==> #[trigger] (t@.decided)(p) is None
        }),
{
    let cut = |image: &Image| -> (at: TimedCut) ensures at == image.cut { image.cut };
    let keep = |next: Image, held: &Image| -> (out: Image)
        ensures
            out.cut == next.cut,
            witness::covering(out.witness.0, held.witness.0),
            witness::covering(out.witness.0, next.witness.0),
    {
        keeping(next, held)
    };
    assert(held::reads(cut, cut_of()));
    let head = held.appended(Records::of(order), next, cut, keep);
    let Some(head) = head else { return None };
    let ghost at = next.cut.basis.version.0 as nat;
    let ghost before = held.image().cut.basis.version.0 as nat;
    let ghost t = applied(s@, at, (log@)(at), head.image().witness.0);
    proof {
        assert forall|p: nat| p <= at && #[trigger] (t.decided)(p) is Some implies
            (t.present)(p) || ledger::reached(horizon((t.decided)(p)->0), t.floor) by {
            if p != at {
                assert((s@.decided)(p) is Some);
                assert(p <= before);
            }
        }
        assert forall|p: nat| 0 < p <= at implies #[trigger] (t.decided)(p) == (log@)(p) by {
            if p <= before { assert((s@.decided)(p) == (log@)(p)); }
            else if p < at { assert((s@.decided)(p) is None && (log@)(p) is None); }
        }
        assert forall|p: nat| at < p implies #[trigger] (t.decided)(p) is None by {
            assert((s@.decided)(p) is None);
        }
    }
    Some((head, Ghost(t)))
}

/// `TransactState::fold_stamped_restore`: the restore's record at `record` decides nothing, and the cut moves to it. The
/// step is `Step.other` for each position through `record`, then `Step.install` of the bound (`applied_is_a_run`).
fn restores_to_its_end(held: &Held<Image>, record: Version, next: Image, s: Ghost<State>, log: Ghost<Log>)
    -> (out: Option<(Held<Image>, Ghost<State>)>)
    requires
        stands(s@, held.image(), log@),
        undecided(log@, held.image().cut.basis.version.0 as nat, record.0 as nat),
        forall|p: nat| held.image().cut.basis.version.0 < p ==> #[trigger] (s@.decided)(p) is None,
    ensures
        out is Some <==> held::moved_to(held.image().cut, record, next.cut),
        out matches Some((head, t)) ==> ({
            &&& head.image().cut == next.cut
            &&& s@.next <= record.0
            &&& t@ == applied(s@, record.0 as nat, None, head.image().witness.0)
            &&& witness::covering(t@.floor, s@.floor)
            &&& stands(t@, head.image(), log@)
            &&& forall|p: nat| record.0 < p ==> #[trigger] (t@.decided)(p) is None
        }),
{
    let cut = |image: &Image| -> (at: TimedCut) ensures at == image.cut { image.cut };
    let keep = |next: Image, held: &Image| -> (out: Image)
        ensures
            out.cut == next.cut,
            witness::covering(out.witness.0, held.witness.0),
            witness::covering(out.witness.0, next.witness.0),
    {
        keeping(next, held)
    };
    assert(held::reads(cut, cut_of()));
    let head = held.restored_to_its_end(record, next, cut, keep);
    let Some(head) = head else { return None };
    let ghost at = record.0 as nat;
    let ghost before = held.image().cut.basis.version.0 as nat;
    let ghost t = applied(s@, at, None, head.image().witness.0);
    proof {
        assert forall|p: nat| p <= at && #[trigger] (t.decided)(p) is Some implies
            (t.present)(p) || ledger::reached(horizon((t.decided)(p)->0), t.floor) by {
            assert(p != at);
            assert((s@.decided)(p) is Some);
            assert(p <= before);
        }
        assert forall|p: nat| 0 < p <= at implies #[trigger] (t.decided)(p) == (log@)(p) by {
            if p <= before {
                assert((s@.decided)(p) == (log@)(p));
            } else {
                assert((log@)(p) is None);
                if p < at { assert((s@.decided)(p) is None); }
            }
        }
        assert forall|p: nat| at < p implies #[trigger] (t.decided)(p) is None by {
            assert((s@.decided)(p) is None);
        }
    }
    Some((head, Ghost(t)))
}

/// Any other control record goes through `TransactState::replace_head`, which refuses a head whose cut moved.
fn a_control_record_keeps_the_cut(held: &Held<Image>, next: Image) -> (out: Option<Held<Image>>)
    requires next.cut.basis.version != held.image().cut.basis.version,
    ensures out is None,
{
    let cut = |image: &Image| -> (at: TimedCut) ensures at == image.cut { image.cut };
    let keep = |next: Image, held: &Image| -> (out: Image) ensures out.cut == next.cut { keeping(next, held) };
    assert(held::reads(cut, cut_of()));
    let out = held.replaced(next, cut, keep);
    out
}

/// Why that refusal is needed. A cut moved over a decision that the head never applied leaves a head that does not stand
/// for its log, and that decides the key again (`DecidedOnce.a_cut_moved_over_a_decision_decides_twice`).
proof fn a_cut_moved_over_a_decision_forgets_it(s: State, next: Image, log: Log, p: nat)
    requires 0 < p <= next.cut.basis.version.0, log(p) is Some, (s.decided)(p) is None,
    ensures !stands(State { next: (next.cut.basis.version.0 + 1) as nat, ..s }, next, log),
{
    let moved = State { next: (next.cut.basis.version.0 + 1) as nat, ..s };
    if stands(moved, next, log) { assert((moved.decided)(p) == log(p)); }
}

/// The records of a group follow one another, so one step applies them exactly where each alone would.
fn applies_in_turn(first: &RecordOrder, second: &RecordOrder) -> (out: Option<Records>)
    ensures
        out is Some <==> second.pair().0 == first.pair().1,
        out matches Some(both) ==> both.span() == (first.pair().0, second.pair().1),
{
    Records::of(first).then(Records::of(second))
}

/// The log holds no decision above `from` through `to`.
pub open spec fn undecided(log: Log, from: nat, to: nat) -> bool {
    forall|p: nat| from < p <= to ==> #[trigger] log(p) is None
}

/// `Committed::fold_entry` and its final check, `Standing::shown` at the cut that `quiet::moved` gives. `moves_cut` holds of a record that decides and of a stamped restore to
/// the head, which decides nothing. Versions that no record has decide nothing. The head's cut then has no
/// decision between itself and the newest record, which is what `applies_a_record` asks of the next one.
fn folds_a_record(moves_cut: bool, at: u64, before: u64, after: u64, previous: Ghost<nat>, log: Ghost<Log>) -> (out: bool)
    requires
        undecided(log@, before as nat, previous@),
        previous@ < at,
        forall|p: nat| previous@ < p < at ==> #[trigger] (log@)(p) is None,
        !moves_cut ==> (log@)(at as nat) is None,
    ensures
        out ==> undecided(log@, after as nat, at as nat),
        out && moves_cut ==> at <= after,
{
    let out = after == quiet::moved(moves_cut, at, before);
    proof {
        if out {
            assert forall|p: nat| after < p <= at implies #[trigger] (log@)(p) is None by {
                if p <= previous@ { assert(before < p); }
                else if p < at { }
                else { assert(p == at); }
            }
        }
    }
    out
}

/// The decisions in flight: every decision of the log above the head is one of them.
pub open spec fn in_flight(pending: Seq<(nat, Slot)>, log: Log, head: nat, end: nat) -> bool {
    forall|p: nat| head < p <= end && #[trigger] log(p) is Some ==>
        exists|i: int| 0 <= i < pending.len() && #[trigger] pending[i] == (p, log(p)->0)
}

/// What a writer shows at the end of its log: the receipts of its head, and each decision in flight.
pub open spec fn shown_in_flight(s: State, log: Log, head: nat, end: nat) -> spec_fn(nat) -> bool {
    |p: nat| (s.present)(p) || (head < p <= end && log(p) is Some)
}

/// A writer appends a decision of `key` at `end`, the end of its own log, only after this lookup. The answer is the check
/// the lost-reply theorem asks for. `deciding` is the answer of `speculation::order::Queue::is_deciding`, whose
/// postcondition compares the slot with every entry of the queue. `stage` refuses a slot that the queue holds, and
/// `retire` removes an entry only when its record is applied, so a decision in flight holds its key until then.
fn decides_at_its_own_head(
    held: &Held<Image>, key: &RetryIdentity, owner: Option<[u8; 32]>, anchor: Place, same_cut: bool, row: Stored, deciding: bool,
    s: Ghost<State>, log: Ghost<Log>, end: Ghost<nat>, pending: Ghost<Seq<(nat, Slot)>>,
) -> (out: Result<Option<Retained<u64>>, u8>)
    requires
        key.valid(),
        stands(s@, held.image(), log@),
        held.image().cut.basis.version.0 <= end@,
        in_flight(pending@, log@, held.image().cut.basis.version.0 as nat, end@),
        !deciding ==> forall|i: int| 0 <= i < pending@.len() ==>
            (#[trigger] pending@[i]).1 != (Slot { owner, key: key.wire(), anchor }),
        same_cut && !deciding ==> row.occupied == shows(s@, Slot { owner, key: key.wire(), anchor }),
    ensures
        out == Ok::<Option<Retained<u64>>, u8>(None) ==> judged(
            log@, end@, shown_in_flight(s@, log@, held.image().cut.basis.version.0 as nat, end@), s@.floor,
            Slot { owner, key: key.wire(), anchor },
        ),
{
    if deciding { return Err(2); }
    let out = lookup(key, owner, anchor, held.get().witness, same_cut, row, s);
    proof {
        let slot = Slot { owner, key: key.wire(), anchor };
        let at = held.image().cut.basis.version.0 as nat;
        let present = shown_in_flight(s@, log@, at, end@);
        if out == Ok::<Option<Retained<u64>>, u8>(None) {
            assert forall|p: nat| 0 < p <= end@ && #[trigger] (log@)(p) is Some implies
                present(p) || ledger::reached(horizon((log@)(p)->0), s@.floor) by {
                if p <= at { assert((s@.decided)(p) == (log@)(p)); }
            }
            assert forall|p: nat| 0 < p <= end@ && #[trigger] (log@)(p) is Some && present(p) implies
                (log@)(p)->0 != slot by {
                if p <= at {
                    assert((s@.decided)(p) == (log@)(p));
                    assert((s@.present)(p));
                    if (log@)(p)->0 == slot { assert(shows(s@, slot)); }
                } else {
                    let i = choose|i: int| 0 <= i < pending@.len() && #[trigger] pending@[i] == (p, (log@)(p)->0);
                    assert(pending@[i].1 != slot);
                }
            }
        }
    }
    out
}

/// The system time of each decision of a log. A control frame has none.
pub type Times = spec_fn(nat) -> Option<Timestamp>;

/// System time does not go back along the first `end` positions of a log.
pub open spec fn rises(times: Times, end: nat) -> bool {
    forall|p: nat, q: nat| 0 < p <= q <= end && (#[trigger] times(p)) is Some && (#[trigger] times(q)) is Some ==>
        (times(p)->0).0 <= (times(q)->0).0
}

/// And `cut` is at or after every decision through it.
pub open spec fn dated(times: Times, cut: TimedCut) -> bool {
    &&& rises(times, cut.basis.version.0 as nat)
    &&& forall|p: nat| 0 < p <= cut.basis.version.0 && (#[trigger] times(p)) is Some ==>
        (times(p)->0).0 <= cut.system_time.0
}

/// The next decision after `previous` keeps the log in order.
proof fn a_decision_does_not_go_back(times: Times, previous: TimedCut, cut: TimedCut)
    requires
        dated(times, previous),
        cut.after(previous),
        forall|p: nat| previous.basis.version.0 < p < cut.basis.version.0 ==> (#[trigger] times(p)) is None,
        times(cut.basis.version.0 as nat) == Some(cut.system_time),
    ensures dated(times, cut),
{
    let before = previous.basis.version.0 as nat;
    let at = cut.basis.version.0 as nat;
    assert forall|p: nat| 0 < p <= at && (#[trigger] times(p)) is Some implies (times(p)->0).0 <= cut.system_time.0 by {
        if p <= before { assert((times(p)->0).0 <= previous.system_time.0); } else { assert(p == at); }
    }
    assert forall|p: nat, q: nat| 0 < p <= q <= at && (#[trigger] times(p)) is Some && (#[trigger] times(q)) is Some
        implies (times(p)->0).0 <= (times(q)->0).0 by {
        if q > before { assert(q == at); }
    }
}

/// Nor does the record of a stamped restore to the head, which decides nothing and keeps the system time.
proof fn a_restore_to_its_end_does_not_go_back(times: Times, previous: TimedCut, record: Version, cut: TimedCut)
    requires
        dated(times, previous),
        held::moved_to(previous, record, cut),
        forall|p: nat| previous.basis.version.0 < p <= record.0 ==> (#[trigger] times(p)) is None,
    ensures dated(times, cut),
{
}

/// `Speculation::unpublished` asks this of every decision before it is sealed. `last` is the last decision in flight, or
/// the head's cut when none is, so by induction the whole log of every writer is in order.
fn appends_in_time(last: TimedCut, cut: TimedCut, times: Ghost<Times>) -> (out: bool)
    requires
        dated(times@, last),
        forall|p: nat| last.basis.version.0 < p < cut.basis.version.0 ==> (#[trigger] (times@)(p)) is None,
        (times@)(cut.basis.version.0 as nat) == Some(cut.system_time),
    ensures out ==> dated(times@, cut),
{
    let out = cut.follows(last);
    proof { if out { a_decision_does_not_go_back(times@, last, cut); } }
    out
}

/// A replay takes the same step, so the head of a new or a recovered writer is at or after every decision of the log. An
/// image that takes the place of a head has its cut (`Held::replaced`).
fn applies_in_time(held: &Held<Image>, order: &RecordOrder, next: Image, times: Ghost<Times>) -> (out: Option<Held<Image>>)
    requires
        dated(times@, held.image().cut),
        forall|p: nat| held.image().cut.basis.version.0 < p < next.cut.basis.version.0 ==>
            (#[trigger] (times@)(p)) is None,
        (times@)(next.cut.basis.version.0 as nat) == Some(next.cut.system_time),
    ensures out matches Some(head) ==> head.image().cut == next.cut && dated(times@, head.image().cut),
{
    let cut = |image: &Image| -> (at: TimedCut) ensures at == image.cut { image.cut };
    let keep = |next: Image, held: &Image| -> (out: Image)
        ensures
            out.cut == next.cut,
            witness::covering(out.witness.0, held.witness.0),
            witness::covering(out.witness.0, next.witness.0),
    {
        keeping(next, held)
    };
    assert(held::reads(cut, cut_of()));
    let head = held.appended(Records::of(order), next, cut, keep);
    let Some(head) = head else { return None };
    proof { a_decision_does_not_go_back(times@, held.image().cut, next.cut); }
    Some(head)
}

/// Above the cut of a head lie only control frames (`folds_a_record`), so the order holds to the end of the log.
proof fn a_recovered_log_rises(times: Times, cut: TimedCut, end: nat)
    requires
        dated(times, cut),
        forall|p: nat| cut.basis.version.0 < p <= end ==> (#[trigger] times(p)) is None,
    ensures rises(times, end),
{
}

/// The rows that the first `n` effects stage.
spec fn rows_before(writes: Seq<bool>, n: nat) -> nat
    decreases n,
{
    if n == 0 { 0 } else { rows_before(writes, (n - 1) as nat) + row_step::rows(writes[n - 1]) }
}

/// The loop of `stage_over`. `writes` says which effects stage a row, and `staged` is what the buffer counts after each
/// of them, and `ends` what it counts at the last event of the effect's own table. An accepted record has one row for each row
/// effect, in the order of the effects and in the table of its effect, and no other.
fn stages_each_row(first: u64, writes: &Vec<bool>, staged: &Vec<u64>, ends: &Vec<Option<u64>>) -> (out: Option<RowStep>)
    requires writes@.len() == staged@.len(), writes@.len() == ends@.len(),
    ensures
        out matches Some(step) ==> {
            &&& step.count() == first as nat + rows_before(writes@, writes@.len())
            &&& forall|j: int| 0 <= j < staged@.len() ==>
                #[trigger] staged@[j] as nat == first as nat + rows_before(writes@, (j + 1) as nat)
            &&& forall|j: int| 0 <= j < ends@.len() && writes@[j] ==> #[trigger] ends@[j] == Some(staged@[j])
        },
{
    let mut step = RowStep::at(first);
    let mut i: usize = 0;
    while i < writes.len()
        invariant
            i <= writes@.len(),
            writes@.len() == staged@.len(),
            writes@.len() == ends@.len(),
            step.count() == first as nat + rows_before(writes@, i as nat),
            forall|j: int| 0 <= j < i ==>
                #[trigger] staged@[j] as nat == first as nat + rows_before(writes@, (j + 1) as nat),
            forall|j: int| 0 <= j < i && writes@[j] ==> #[trigger] ends@[j] == Some(staged@[j]),
        decreases writes@.len() - i,
    {
        let Some(next) = step.after(writes[i], staged[i], ends[i]) else { return None };
        assert(rows_before(writes@, (i + 1) as nat)
            == rows_before(writes@, i as nat) + row_step::rows(writes@[i as int]));
        step = next;
        i += 1;
    }
    Some(step)
}

} // verus!

fn main() {}
