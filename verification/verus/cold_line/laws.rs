//! A file is told as asked by an erase only if an audit that passed read it.

use vstd::prelude::*;

use super::asked_step::asked_at;

verus! {

/// Every file that the owed roots which an audit judged name was read by an audit that passed.
pub open spec fn judged_were_read(owed: Seq<Set<int>>, judged: Seq<bool>, read: Set<int>) -> bool {
    &&& owed.len() == judged.len()
    &&& forall|i: int, file: int| 0 <= i < owed.len() && #[trigger] judged[i] && #[trigger] owed[i].contains(file) ==> read.contains(file)
}

/// `named` are the files of the published root that a job plans over, `walked` those of the roots that the pass opened, `owed`
/// those of each root that owes the erase a job, and `read` those that an audit which passed read.
///
/// The premises are facts about storage: an audit that passed read what its pass opened, and a file of the planned root that
/// the pass did not open was published under masks that lack the erase, so the writer recorded a root that names it as owed
/// before it published the planned one.
fn a_told_file_was_read(
    Ghost(named): Ghost<Set<int>>, Ghost(walked): Ghost<Set<int>>, Ghost(owed): Ghost<Seq<Set<int>>>, Ghost(read): Ghost<Set<int>>,
    Ghost(file): Ghost<int>, passed: Option<i64>, covered: bool, audit_owed: bool, judged: &[bool],
) -> (out: Option<i64>)
    requires
        named.contains(file),
        covered && passed is Some ==> walked.subset_of(read),
        walked.contains(file) || exists|i: int| 0 <= i < owed.len() && #[trigger] owed[i].contains(file),
        judged_were_read(owed, judged@, read),
    ensures
        out is Some ==> read.contains(file),
{
    let out = asked_at(passed, covered, audit_owed, judged);
    proof {
        if out is Some && !walked.contains(file) {
            let i = choose|i: int| 0 <= i < owed.len() && #[trigger] owed[i].contains(file);
            assert(judged@[i]);
        }
    }
    out
}

/// The case that the law is about. A merge logs a file, the erase commits, and its pass covers the root from before the file.
/// Then the next root names the file and owes the erase a job. The audit passed and covered the database, and the file is not
/// told as asked.
fn a_file_that_was_only_in_the_log_is_not_told(passed: i64)
{
    let judged = [false];
    let told = asked_at(Some(passed), true, false, &judged);
    assert(!judged@[0]);
    assert(told is None);
}

/// Where every file was in the root that the pass covered nothing is owed, so the line is told and no file stays for ever.
fn a_covered_database_without_a_debt_is_told(passed: i64)
{
    let judged: [bool; 0] = [];
    let told = asked_at(Some(passed), true, false, &judged);
    assert(told == Some(passed));
}

}
