use crate::family::{Joined, NamedDeadlines, answered, deadline_passes, second_reading};
use crate::opening::{is_left, leaves_rows, left_through, still_serves};
use crate::order::{Review, Settled, Step, is_next, raised};
use crate::page::{KeylessPage, LeftRows, judged};
use crate::roots::{Kept, NoOlderUploads, Root, RootPastErases, carried, named, same};
use vstd::prelude::*;

verus! {

/// The positions of a ledger's entries, ascending. The entry of number `n` is the one at `n - 1`.
spec fn ledger(positions: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < j < positions.len() ==> positions[i] < positions[j]
}

/// `settled` names an entry of the ledger, and `done` holds of every entry up to it.
spec fn honest(positions: Seq<u64>, done: spec_fn(u64) -> bool, settled: Option<Settled>) -> bool {
    match settled {
        None => true,
        Some(last) => 1 <= last.entries <= positions.len() && positions[last.entries - 1] == last.through
            && forall|i: int| 0 <= i < last.entries ==> done(#[trigger] positions[i]),
    }
}

/// A word that is honest passes no erase that is not settled: each such entry lies above it.
proof fn no_unsettled_erase_lies_below(positions: Seq<u64>, done: spec_fn(u64) -> bool, settled: Settled, i: int)
    requires ledger(positions), honest(positions, done, Some(settled)), 0 <= i < positions.len(), !done(positions[i]),
    ensures positions[i] > settled.through,
{
    if i < settled.entries {
        assert(done(positions[i]));
    }
}

/// Raising keeps the word honest, whoever raised it before, if each finished review is of a settled erase.
fn raising_never_passes_an_unsettled_erase(
    settled: Option<Settled>, review: Review, Ghost(positions): Ghost<Seq<u64>>, Ghost(done): Ghost<spec_fn(u64) -> bool>,
) -> (out: Option<Settled>)
    requires
        ledger(positions), honest(positions, done, settled),
        1 <= review.entry() <= positions.len(), positions[review.entry() - 1] == review.at(),
        review.done() == 5 ==> done(review.at()),
    ensures
        out is Some ==> honest(positions, done, out),
        out matches Some(next) ==> (settled matches Some(last) ==> last.through < next.through),
{
    let out = raised(settled, review);
    proof {
        if let Some(next) = out {
            assert forall|i: int| 0 <= i < next.entries implies done(#[trigger] positions[i]) by {
                if i < next.entries - 1 {
                    assert(settled is Some);
                }
            }
        }
    }
    out
}

/// The five readings in their order finish a review. A failed one ends it.
fn five_readings_in_their_order_finish_a_review(
    position: u64, number: u64, receipts: bool, sources: bool, deadlines: bool, images: bool, family: bool,
) {
    let begun = Review::of(position, number);
    let Some(after) = begun.passed(Step::Receipt, receipts) else { assert(!receipts); return; };
    let Some(after) = after.passed(Step::Sources, sources) else { assert(!sources); return; };
    let Some(after) = after.passed(Step::Deadlines, deadlines) else { assert(!deadlines); return; };
    let Some(after) = after.passed(Step::Images, images) else { assert(!images); return; };
    let Some(after) = after.passed(Step::Family, family) else { assert(!family); return; };
    assert(after.done() == 5);
    let first = raised(None, after);
    assert(first is Some <==> number == 1 && position < u64::MAX);
}

/// The family is never read before the images: such a review is over.
fn the_family_is_read_after_the_images(review: Review)
    requires review.done() == 3,
{
    let early = review.passed(Step::Family, true);
    assert(early is None);
}

/// No fork holds the record for ever. Once each one that joined ended or is known to be born clean, and its images were read, the
/// record rises by the next entry, whatever the receipt says of the fork.
fn the_record_rises_once_each_fork_that_joined_was_read_or_ended(
    settled: Option<Settled>, position: u64, number: u64, late: &[Joined], later: &[Joined],
) -> (out: Option<Settled>)
    requires
        is_next(settled, position, number),
        forall|i: int| 0 <= i < late@.len() ==> answered(#[trigger] late@[i]),
        forall|i: int| 0 <= i < later@.len() ==> answered(#[trigger] later@[i]),
    ensures out matches Some(next) && next.through == position && next.entries == number,
{
    let review = Review::of(position, number).passed(Step::Receipt, true);
    let Some(review) = review else { return None; };
    let Some(review) = review.passed(Step::Sources, crate::family::all_answered(late)) else { return None; };
    let Some(review) = review.passed(Step::Deadlines, true) else { return None; };
    let Some(review) = review.passed(Step::Images, true) else { return None; };
    let Some(review) = review.passed(Step::Family, second_reading(later, false)) else { return None; };
    raised(settled, review)
}

/// An entry that names versions never leaves while a fork joined that nobody asked for its deadlines, clean or not.
fn a_fork_that_was_not_asked_keeps_the_times_of_the_entry(review: Review, later: &[Joined])
    requires later@.len() > 0,
{
    let over = review.passed(Step::Family, second_reading(later, true));
    assert(over is None);
}

/// A database of the family that has no head yet. With its entry the times of the versions would go, so the entry waits. The
/// record alone goes on.
fn an_entry_waits_for_a_database_without_a_head(review: Review)
    requires review.done() == 2,
{
    let leaves = deadline_passes(Some(NamedDeadlines::NotKnown), true);
    assert(!leaves);
    let stays = deadline_passes(Some(NamedDeadlines::NotKnown), false);
    let next = review.passed(Step::Deadlines, stays);
    assert(next is Some);
}

/// A named entry that can leave would also pass both family gates if it stayed.
fn removal_requires_a_complete_deadline_read(late: &[Joined], said: Option<NamedDeadlines>) {
    let retirement = deadline_passes(said, true) && second_reading(late, true);
    let record = deadline_passes(said, false) && second_reading(late, false);
    assert(retirement ==> record);
    assert(retirement ==> late@.len() == 0 && (said is None || said == Some(NamedDeadlines::Free)));
}

/// A birth that failed never gets a head. Once its disposal is settled it holds no entry, so none waits for it for ever.
fn a_member_that_never_gets_a_head_ends(review: Review, forgets_times: bool)
    requires review.done() == 2,
{
    let next = review.passed(Step::Deadlines, deadline_passes(None, forgets_times));
    assert(next is Some);
}

/// Some erase from entry `from` up to entry `to` hides all that a page may hold. `hides[i]` says it of entry `i`.
spec fn explained(hides: Seq<bool>, from: int, to: int) -> bool {
    exists|i: int| from <= i < to && #[trigger] hides[i]
}

/// A reader before X sees the same as today. Today every row of the ledger is in memory. Here the first `cut` entries stay in
/// the bucket. A page without a key, which the audit counted as clean, is then answered as with the whole ledger. Where the
/// bucket was not read the answer is "not known", and never "lost" or "erased" without an erase.
fn a_reader_before_x_sees_the_same_as_today(
    held: bool, left: LeftRows, Ghost(hides): Ghost<Seq<bool>>, Ghost(cut): Ghost<int>,
) -> (out: KeylessPage)
    requires
        0 <= cut <= hides.len(),
        held == explained(hides, cut, hides.len() as int),
        left is Nothing ==> !explained(hides, 0, cut),
        left matches LeftRows::Read(says) ==> says == explained(hides, 0, cut),
    ensures
        out is Erased ==> explained(hides, 0, hides.len() as int),
        out is Lost ==> !explained(hides, 0, hides.len() as int),
        out is NotKnown ==> left is NotKnown,
{
    let out = judged(held, left);
    proof {
        let end = hides.len() as int;
        if explained(hides, cut, end) {
            let i = choose|i: int| cut <= i < end && #[trigger] hides[i];
            assert(0 <= i < end && hides[i]);
        }
        if explained(hides, 0, cut) {
            let i = choose|i: int| 0 <= i < cut && #[trigger] hides[i];
            assert(0 <= i < end && hides[i]);
        }
        if explained(hides, 0, end) {
            let i = choose|i: int| 0 <= i < end && #[trigger] hides[i];
            if i < cut { assert(0 <= i < cut && hides[i]); } else { assert(cut <= i < end && hides[i]); }
        }
    }
    out
}

/// A root by its contents.
spec fn id(root: Root) -> (u64, Seq<u8>) { (root.at, root.digest@) }

/// The root holds nothing of the first `n` erases. `clean(root, k)` says that it holds nothing of the erase of number `k + 1`.
spec fn clean_through(clean: spec_fn((u64, Seq<u8>), int) -> bool, root: (u64, Seq<u8>), n: int) -> bool {
    forall|k: int| 0 <= k < n ==> #[trigger] clean(root, k)
}

/// What a marker says of a database is right for each of the first `n` erases. `later` are the roots that the database published
/// after the review of the marker.
spec fn right(kept: Kept, later: spec_fn((u64, Seq<u8>)) -> bool, clean: spec_fn((u64, Seq<u8>), int) -> bool, n: int) -> bool {
    &&& forall|k: int| 0 <= k < kept.listed().len() ==> clean_through(clean, id(#[trigger] kept.listed()[k]), n)
    &&& kept.from() matches Some(from) ==>
        forall|root: (u64, Seq<u8>)| #[trigger] later(root) && from <= root.0 ==> clean_through(clean, root, n)
}

/// The premise that [`NoOlderUploads`] stands for. A root that is published after the review holds nothing of an erase that no
/// root under it holds. These are the roots that the review read, or without one the roots of the birth, as `born` says.
spec fn later_roots_add_nothing(
    read: Seq<Root>, born: bool, later: spec_fn((u64, Seq<u8>)) -> bool, clean: spec_fn((u64, Seq<u8>), int) -> bool, n: int,
) -> bool {
    (if read.len() == 0 { born } else { forall|i: int| 0 <= i < read.len() ==> clean_through(clean, id(#[trigger] read[i]), n) })
        ==> forall|root: (u64, Seq<u8>)| #[trigger] later(root)
            && (forall|i: int| 0 <= i < read.len() ==> (#[trigger] read[i]).at < root.0) ==> clean_through(clean, root, n)
}

proof fn an_admitted_root_is_clean(
    kept: Kept, root: Root, later: spec_fn((u64, Seq<u8>)) -> bool, clean: spec_fn((u64, Seq<u8>), int) -> bool, n: int,
)
    requires
        right(kept, later, clean, n), kept.is_admitted(root),
        later(id(root)) || named(kept.listed(), kept.listed().len() as int, root),
    ensures clean_through(clean, id(root), n),
{
    if named(kept.listed(), kept.listed().len() as int, root) {
        let k = choose|k: int| 0 <= k < kept.listed().len() && same(#[trigger] kept.listed()[k], root);
        assert(id(kept.listed()[k]) == id(root));
    }
}

/// One marker speaks for every erase through its own. The marker before was right for the first `n` erases, and the review looked
/// at the next one only. `earlier` are the roots published after the review before, `later` those after this one.
fn a_marker_speaks_for_every_erase_up_to_its_own(
    before: &Kept, read: &[Root], uploads: NoOlderUploads, Ghost(n): Ghost<int>,
    Ghost(earlier): Ghost<spec_fn((u64, Seq<u8>)) -> bool>, Ghost(later): Ghost<spec_fn((u64, Seq<u8>)) -> bool>,
    Ghost(clean): Ghost<spec_fn((u64, Seq<u8>), int) -> bool>,
) -> (out: Kept)
    requires
        0 <= n, right(*before, earlier, clean, n),
        forall|i: int| 0 <= i < read@.len() ==> clean(id(#[trigger] read@[i]), n),
        forall|i: int| 0 <= i < read@.len() && before.is_admitted(#[trigger] read@[i])
            ==> earlier(id(read@[i])) || named(before.listed(), before.listed().len() as int, read@[i]),
        later_roots_add_nothing(read@, before.from() is Some, later, clean, n + 1),
    ensures right(out, later, clean, n + 1),
{
    let out = carried(before, read, uploads);
    proof {
        assert forall|i: int| 0 <= i < read@.len() && before.is_admitted(#[trigger] read@[i])
            implies clean_through(clean, id(read@[i]), n + 1) by {
            an_admitted_root_is_clean(*before, read@[i], earlier, clean, n);
            assert(clean(id(read@[i]), n));
        }
        assert forall|k: int| 0 <= k < out.listed().len() implies clean_through(clean, id(#[trigger] out.listed()[k]), n + 1) by {
            let root = out.listed()[k];
            let i = choose|i: int| 0 <= i < read@.len() && same(#[trigger] read@[i], root);
            assert(id(read@[i]) == id(root));
            if named(before.listed(), before.listed().len() as int, root) {
                let j = choose|j: int| 0 <= j < before.listed().len() && same(#[trigger] before.listed()[j], root);
                assert(same(before.listed()[j], read@[i]));
            }
            assert(before.is_admitted(read@[i]));
        }
        if let Some(from) = out.from() {
            assert forall|root: (u64, Seq<u8>)| #[trigger] later(root) && from <= root.0 implies clean_through(clean, root, n + 1) by {
                assert forall|i: int| 0 <= i < read@.len() implies (#[trigger] read@[i]).at < root.0 by {
                    assert(before.is_admitted(read@[i]));
                }
            }
        }
    }
    out
}

/// Before the first erase every root is clean, and so is each root of a database that was born clean.
fn a_database_that_was_born_clean_starts_right(
    born: bool, Ghost(later): Ghost<spec_fn((u64, Seq<u8>)) -> bool>, Ghost(clean): Ghost<spec_fn((u64, Seq<u8>), int) -> bool>, Ghost(n): Ghost<int>,
) -> (out: Kept)
    requires born ==> forall|root: (u64, Seq<u8>)| #[trigger] later(root) ==> clean_through(clean, root, n),
    ensures right(out, later, clean, n), !born ==> forall|root: Root| !out.is_admitted(root),
{
    Kept::born(born)
}

/// An opening hides the same as today. `names[i]` says whether entry `i` names one version that the root of the opening holds.
/// The marker is right for the settled entries, so the entries whose rows are read name the version if any entry does. `asked` is
/// the root that the marker and the register were asked about. It can be another than the one that is open.
fn an_opening_hides_the_same_as_today(
    settled: Settled, kept: &Kept, database: [u8; 16], asked: Root, opened: Root, published: bool,
    Ghost(positions): Ghost<Seq<u64>>, Ghost(done): Ghost<spec_fn(u64) -> bool>, Ghost(names): Ghost<Seq<bool>>,
    Ghost(later): Ghost<spec_fn((u64, Seq<u8>)) -> bool>, Ghost(clean): Ghost<spec_fn((u64, Seq<u8>), int) -> bool>,
) -> (through: Option<u64>)
    requires
        ledger(positions), honest(positions, done, Some(settled)), names.len() == positions.len(),
        right(*kept, later, clean, settled.entries as int),
        published && kept.is_admitted(asked) ==> later(id(asked)) || named(kept.listed(), kept.listed().len() as int, asked),
        forall|i: int| 0 <= i < names.len() && clean(id(opened), i) ==> !#[trigger] names[i],
    ensures
        explained(names, 0, names.len() as int)
            <==> exists|i: int| 0 <= i < names.len() && !is_left(through, positions[i]) && #[trigger] names[i],
{
    let past = RootPastErases::of(database, asked, settled.through, kept, published);
    let through = left_through(past.as_ref(), &database, Some(opened));
    proof {
        assert forall|i: int| 0 <= i < names.len() && is_left(through, positions[i]) implies !#[trigger] names[i] by {
            an_admitted_root_is_clean(*kept, asked, later, clean, settled.entries as int);
            assert(id(asked) == id(opened));
            if i >= settled.entries {
                assert(positions[settled.entries - 1] < positions[i]);
            }
            assert(clean(id(opened), i));
        }
        if explained(names, 0, names.len() as int) {
            let i = choose|i: int| 0 <= i < names.len() && #[trigger] names[i];
            assert(!is_left(through, positions[i]) && names[i]);
        }
    }
    through
}

/// An entry above the settled ones is always read, whatever the opening found.
fn an_opening_reads_every_entry_that_is_not_settled(
    settled: Settled, kept: &Kept, database: [u8; 16], root: Root, published: bool, position: u64,
    Ghost(positions): Ghost<Seq<u64>>, Ghost(done): Ghost<spec_fn(u64) -> bool>, Ghost(i): Ghost<int>,
)
    requires
        ledger(positions), honest(positions, done, Some(settled)),
        0 <= i < positions.len(), positions[i] == position, !done(position),
{
    let past = RootPastErases::of(database, root, settled.through, kept, published);
    let left = leaves_rows(left_through(past.as_ref(), &database, Some(root)), position);
    proof { no_unsettled_erase_lies_below(positions, done, settled, i); }
    assert(!left);
}

fn extending_masks_keeps_both_restrictions(prior: Option<u64>, suffix: Option<u64>, now: Option<u64>) -> (out: bool)
    ensures out == (crate::opening::still_serves_spec(prior, now) && crate::opening::still_serves_spec(suffix, now)),
{
    still_serves(crate::opening::combined_bound(prior, suffix), now)
}

/// The word about one root is none about another one. Masks that were read short under it are not used then.
fn a_word_about_one_root_does_not_serve_another(past: &RootPastErases, database: [u8; 16], first: Root, second: Root)
    requires !same(first, second),
{
    let read = left_through(Some(past), &database, Some(first));
    let now = left_through(Some(past), &database, Some(second));
    let serves = still_serves(read, now);
    proof {
        if let Some(last) = read {
            assert(is_left(read, last));
            assert(!is_left(now, last));
        }
    }
    assert(read is Some ==> !serves);
}

/// An answer about named rows is the same as today, or it says which entry it lacks. `names[i]` says whether entry `i` names the
/// row, `out[i]` whether its rows stayed in the ledger, and `asked[i]` whether the question is about it.
fn an_answer_about_named_rows_lacks_no_entry_that_was_asked(
    left: Option<usize>, held: bool, Ghost(names): Ghost<Seq<bool>>, Ghost(out): Ghost<Seq<bool>>, Ghost(asked): Ghost<Seq<bool>>,
) -> (answer: Result<bool, usize>)
    requires
        names.len() == out.len(), names.len() == asked.len(),
        held <==> exists|i: int| 0 <= i < names.len() && !out[i] && #[trigger] names[i],
        left is None ==> forall|i: int| 0 <= i < names.len() && #[trigger] out[i] ==> !asked[i],
        left matches Some(entry) ==> entry < names.len() && out[entry as int] && asked[entry as int],
    ensures
        answer matches Ok(named) ==> (named ==> explained(names, 0, names.len() as int))
            && forall|i: int| 0 <= i < names.len() && asked[i] && #[trigger] names[i] ==> named,
        answer matches Err(entry) ==> entry < names.len() && out[entry as int] && asked[entry as int],
{
    let answer = crate::left_step::answered(left, held);
    proof {
        if left is None {
            assert forall|i: int| 0 <= i < names.len() && asked[i] && #[trigger] names[i] implies held by {
                assert(!out[i]);
            }
        }
    }
    answer
}

}
