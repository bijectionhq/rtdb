// What a scan leaves out, and what it never reads.

use vstd::prelude::*;

use crate::family_step::*;

verus! {

fn a_parked_read_has_both_authorities(covered: Option<bool>, local: Option<bool>, recorded: u64, answered: Option<u64>) {
    if !member_gate(Evidence::Coverage(covered)) { return; }
    if !member_gate(Evidence::Route(local)) { return; }
    let by = read_by(Rest::Parked { recorded, answered });
    assert(by is Prefix ==> covered == Some(true) && local != Some(false) && answered == Some(recorded));
    assert(by == ReadBy::Prefix(Prefix::Recorded) <==> answered == Some(recorded));
}

fn two_resumptions_name_one_root(held: u128, first: u128, second: u128) {
    let a = resumes_roster(held, first);
    let b = resumes_roster(held, second);
    assert(a && b ==> first == second);
}

/// FAMILY-WALK-1: whatever is not wholly disposed of has its children looked at, so no live descendant hides behind it.
fn no_living_child_is_hidden(met: Met) {
    let taken = takes(met);
    assert(taken is Nothing ==> met is Disposed);
}

/// FAMILY-WALK-2: a parked member that no round confirms is read by nobody.
fn an_unconfirmed_prefix_is_not_read(recorded: u64) {
    let by = read_by(Rest::Parked { recorded, answered: None });
    assert(by is Nobody);
}

/// What the records of a cell say, one database at a time. `bore` is what the birth records and the lists of children agree on.
trait Records {
    spec fn bore(&self, parent: u128, child: u128) -> bool;

    fn rung(&self, database: u128) -> (rung: Rung)
        ensures rung matches Rung::Child { parent, listed: true } ==> self.bore(parent, database);
}

/// Each database on `path` was born of the next one.
spec fn is_line<R: Records>(records: &R, path: Seq<u128>) -> bool {
    forall|i: int| 0 <= i < path.len() - 1 ==> records.bore(path[i + 1], #[trigger] path[i])
}

/// FAMILY-WALK-3: a member is read by the right to `root` only if an unbroken line of recorded births leads from it to `root`,
/// and the climb ends whatever the records say.
fn only_a_descendant_is_read<R: Records>(records: &R, member: u128, root: u128, most: usize) -> (reached: bool)
    ensures reached ==> exists|path: Seq<u128>| path.len() > 0 && path[0] == member && #[trigger] is_line(records, path)
        && records.bore(root, path.last()),
{
    let mut climb = Climb::from(member, most);
    loop
        invariant
            climb.is_sound(), climb.most == most, climb.path@[0] == member, is_line(records, climb.path@),
        decreases most - climb.path@.len(),
    {
        let ghost before = climb.path@;
        let rung = records.rung(climb.at());
        match climb.rise(rung, root) {
            Rise::On => {
                proof {
                    let after = climb.path@;
                    assert forall|i: int| 0 <= i < after.len() - 1 implies records.bore(after[i + 1], #[trigger] after[i]) by {
                        if i < before.len() - 1 { assert(records.bore(before[i + 1], before[i])); }
                    }
                }
            }
            Rise::Reached => {
                assert(is_line(records, climb.path@));
                return true;
            }
            Rise::Refused => return false,
        }
    }
}

}
