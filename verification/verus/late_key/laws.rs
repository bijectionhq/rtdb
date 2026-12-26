use crate::late_key::{self, gone, BeforeCut, Cut, Regions};
use vstd::prelude::*;

verus! {

/// One region's place for the keyring. `punctured` is that the object's leaves are gone from it.
enum Place {
    Empty,
    Keys { punctured: bool },
    Tombstone,
}

struct Home {
    serving: Place,
    recovery: Place,
    /// The key that wraps every keyring of the family.
    family: bool,
}

spec fn opens(home: Home, place: Place) -> bool {
    match place {
        Place::Keys { punctured } => home.family && !punctured,
        Place::Empty | Place::Tombstone => false,
    }
}

/// What an answer of the key home says about its two regions.
spec fn answers(home: Home, regions: Regions) -> bool {
    match regions {
        Regions::Retired => home.serving is Tombstone && home.recovery is Tombstone,
        Regions::Live => match (home.serving, home.recovery) {
            (Place::Keys { punctured: served }, Place::Keys { punctured: followed }) => served ==> followed,
            _ => false,
        },
        Regions::Absent => home.serving is Empty,
        Regions::Behind => true,
    }
}

spec fn cut_done(home: Home, cut: Cut) -> bool {
    match cut {
        Cut::Nothing => true,
        Cut::Object => home.serving is Tombstone || home.serving == (Place::Keys { punctured: true }),
        Cut::Family => !home.family,
    }
}

/// What a writer, a reader or an erase can do to one place at any later time. Only an empty place takes a new keyring.
spec fn place_later(before: Place, after: Place) -> bool {
    match before {
        Place::Empty => true,
        Place::Keys { punctured } => match after {
            Place::Keys { punctured: now } => punctured ==> now,
            Place::Tombstone => true,
            Place::Empty => false,
        },
        Place::Tombstone => after is Tombstone,
    }
}

spec fn later(before: Home, after: Home) -> bool {
    place_later(before.serving, after.serving) && place_later(before.recovery, after.recovery) && (after.family ==> before.family)
}

/// Once the key counts as destroyed, neither region opens the object, and no later write of the slept writer changes that.
fn a_destroyed_key_opens_nothing_again(
    cut: Cut, regions: Regions, Ghost(home): Ghost<Home>, Ghost(after): Ghost<Home>,
) -> (out: bool)
    requires answers(home, regions), cut_done(home, cut), later(home, after),
    ensures out ==> !opens(after, after.serving) && !opens(after, after.recovery),
{
    late_key::is_gone(cut, regions)
}

/// On the failure path, neither the original refusal alone nor a live family discharges a key.
fn family_recovery_preserves_the_failure<E>(
    error: E, retired: Option<bool>, Ghost(home): Ghost<Home>, Ghost(after): Ghost<Home>,
) -> (out: Result<(), E>)
    requires retired == Some(true) ==> !home.family, later(home, after),
    ensures
        out is Ok ==> !opens(after, after.serving) && !opens(after, after.recovery),
        retired != Some(true) ==> out == Err(error),
        retired == Some(true) ==> out is Ok,
{
    late_key::after_failed_cut(error, retired)
}

/// The first settlement alone cannot discharge a live key, even if a later read would report a tombstone.
fn a_live_key_needs_a_confirmed_cut(first: Regions, punctured: bool, second: Regions) -> (out: bool)
    ensures out <==> first is Retired || (first is Live && punctured && (second is Live || second is Retired)),
{
    match late_key::before_cut(first) {
        BeforeCut::Done => true,
        BeforeCut::Retry => false,
        BeforeCut::Puncture => punctured && late_key::is_gone(Cut::Object, second),
    }
}

/// The tombstone and the family's end always count, so a repeated pass ends.
fn a_tombstone_always_counts(cut: Cut, regions: Regions) -> (out: bool)
    ensures (regions is Retired || cut is Family) ==> out,
{
    late_key::is_gone(cut, regions)
}

/// A name with no keyring yet never counts: the writer that claimed it can create one that opens its upload.
fn an_absent_keyring_never_counts(cut: Cut) -> (out: bool)
    requires !(cut is Family),
    ensures !out,
{
    late_key::is_gone(cut, Regions::Absent)
}

}
