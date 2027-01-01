#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/algebra/members.rs"]
pub mod members;
pub mod algebra { pub use crate::members; }

#[path = "../../../rust/crates/erasure/src/joins.rs"]
mod production;

#[path = "../../../rust/crates/erasure/src/passes/erasure/answers/retirement.rs"]
mod retirement;

use vstd::prelude::*;

verus! {

/// A wrong address retires the answer. A failed binding at the right address blocks the pass.
fn only_a_checked_miss_survives(imaged: bool, issuer: bool, recorded: bool, cut: u64, address: u64, checked: Result<bool, u8>) {
    let has_image = matches!(retirement::home(imaged, issuer), retirement::Home::Imaged);
    let evidence = if retirement::addressed(cut, address) { Some(checked) } else { None };
    let judge = || -> (v: Option<Result<bool, u8>>) ensures v == evidence { evidence };
    let result = retirement::retire(has_image, recorded, judge);
    assert(result == if imaged && recorded && cut == address { checked } else { Ok::<bool, u8>(true) });
}

/// One root of a database: its position and whether it holds a row the erase covers.
struct Root {
    position: u64,
    covered: bool,
}

/// Over the two facts a recorded walk states, an accepted birth root holds nothing the erase covers.
fn an_accepted_birth_is_clean(
    Ghost(owned): Ghost<Set<Root>>, Ghost(proved): Ghost<Set<Root>>, Ghost(root): Ghost<Root>, newest: Option<u64>, held: bool, at: u64,
)
    requires
        owned.contains(root),
        root.position == at,
        held == proved.contains(root),
        forall|r: Root| #[trigger] proved.contains(r) ==> !r.covered,
        forall|r: Root| #[trigger] owned.contains(r) && (newest matches Some(newest) ==> newest < r.position) ==> !r.covered,
{
    if production::starts_clean(true, newest, held, at) {
        assert(!root.covered);
    }
}

/// Both facts that [`an_accepted_birth_is_clean`] takes of a recorded walk hold of what [`production::collect`] returns.
/// The premises are facts about storage: an image that resolved the erase holds nothing it covers, and neither does a root
/// the owner publishes after the one the walk opened.
fn a_collected_walk_proves_clean_births(
    opened: production::OpenedRoot, listed: &[production::ListedRoot], Ghost(covered): Ghost<spec_fn((u64, [u8; 32])) -> bool>,
    Ghost(birth): Ghost<(u64, [u8; 32])>,
)
    requires
        opened.resolved ==> !covered((opened.at, opened.digest)),
        forall|i: int| 0 <= i < listed@.len() && (#[trigger] listed@[i]).resolved ==> !covered(production::named(listed@[i])),
        opened.resolved ==> forall|root: (u64, [u8; 32])| (opened.published ==> opened.at < root.0) ==> !#[trigger] covered(root),
{
    if let Some(walk) = production::collect(&opened, listed) {
        let (newest, held) = walk.into_roots();
        assert(held@.contains(birth) ==> !covered(birth));
        assert((newest matches Some(top) ==> top < birth.0) ==> !covered(birth));
    }
}

/// When the caller skips the listing, no published root can gain credit from an empty list.
fn skipping_the_listing_names_no_root(opened: production::OpenedRoot) {
    if !production::needs_listing(opened.resolved, opened.published) {
        let result = production::collect(&opened, &[]);
        assert(result.is_some() == opened.resolved);
        if let Some(walk) = result {
            let (newest, held) = walk.into_roots();
            assert(!opened.published && newest is None && held@.len() == 0);
        }
    }
}

/// A pass that is not due leaves no root of the database unjudged, and its newest published root is covered.
fn a_pass_that_is_not_due_judged_every_root(covered: Option<u64>, through: u64, judged: &[bool], Ghost(i): Ghost<int>)
    requires 0 <= i < judged@.len(),
{
    if !production::pass_due(covered, through, judged) {
        assert(judged@[i]);
        assert(covered matches Some(covered) && covered >= through);
    }
}

/// The two facts that `RTDB.Erase.DroppedRoot` takes of a judged root: the audit opened it, or a published root replaced it.
fn a_judged_root_was_opened_or_replaced(opened: bool, at: u64, newest: Option<u64>) {
    if production::audit_judged(opened, at, newest) && !opened { assert(newest matches Some(newest) && at <= newest); }
}

/// A receipt that goes out judged each root of both of its readings (`RTDB.Erase.DroppedRoot.Receipt`).
fn a_receipt_judged_both_readings(first: &[bool], reached: bool, later: &[bool], Ghost(i): Ghost<int>, Ghost(j): Ghost<int>)
    requires 0 <= i < first@.len(), 0 <= j < later@.len(),
{
    if let Some(asked) = production::ask_first(first) {
        if let production::LaterReading::Judged = asked.finish(reached, later) {
            assert(first@[i] && later@[j] && !reached);
        }
    }
}

/// `first` is the owed root whose files a later root at `at` still names (`RTDB.Erase.PendingRoot`, field `told`).
fn a_walk_that_tells_knew_the_first_owed_root(owed: &[production::OwedRoot], at: u64, Ghost(first): Ghost<int>)
    requires 0 <= first < owed@.len(), owed@[first].at <= at,
{
    if production::tells_later(owed, at) { assert(owed@[first].known); }
}

/// If the walk records an image with any closed units, staging was read successfully and was clean.
fn resolved_images_exclude_closed_staging(resolution: Option<u64>, closed: usize, carries: Result<bool, u8>) {
    let result = match production::inspect_image(resolution, closed) {
        production::Inspection::Finished(clean) => Ok::<bool, u8>(clean),
        production::Inspection::Staging(check) => check.finish(carries),
    };
    assert((result == Ok::<bool, u8>(true)) == (resolution is Some && (closed == 0 || carries == Ok::<bool, u8>(false))));
    assert(result matches Err(error) ==> resolution is Some && closed > 0 && carries == Err::<bool, u8>(error));
    if resolution.is_some() && closed > 0 {
        assert(carries matches Err(error) ==> result == Err::<bool, u8>(error));
    }
}

/// At or beyond any missed debt, the walk must prove this very root by name.
fn a_missed_debt_requires_direct_evidence(owed: &[production::OwedRoot], newest: Option<u64>, held: bool, at: u64, Ghost(i): Ghost<int>)
    requires 0 <= i < owed@.len(), owed@[i].at <= at, !owed@[i].known,
{
    let accepted = production::proves_birth(owed, newest, held, at);
    assert(accepted == held);
}

fn an_unwalked_owner_proves_nothing(newest: Option<u64>, held: bool, at: u64) {
    let accepted = production::starts_clean(false, newest, held, at);
    assert(!accepted);
}

}

fn main() {}
