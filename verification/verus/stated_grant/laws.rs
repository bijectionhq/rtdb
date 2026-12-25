//! A right that nobody wrote is never given, and a right that can never be used is never accepted.

use super::stated_grant::*;
use vstd::prelude::*;

verus! {

/// GRANT-1: whatever else a grant says, an account erases only where the grant says `erase`, and then over all labels.
fn only_erase_erases(stated: Stated) -> (erases: bool)
    ensures
        erases ==> stated.erase && stated.all_labels && !(stated.access is Deny),
{
    match give(stated) {
        Ok(given) => {
            proof {
                assert(!holds_of(Contradiction::EraseOfSomeLabels, stated));
                assert(!holds_of(Contradiction::EraseDenied, stated));
            }
            given.erase
        }
        Err(_) => false,
    }
}

/// GRANT-2: Control beside a grant changes no right but the footprint read, and it never takes that from a reader.
fn control_adds_the_footprint_alone(stated: Stated)
    requires
        !stated.control,
{
    let plain = give(stated);
    let operator = give(Stated { control: true, ..stated });
    if let (Ok(plain), Ok(operator)) = (plain, operator) {
        assert(operator.read == plain.read && operator.write == plain.write && operator.handoff == plain.handoff);
        assert(operator.protected == plain.protected && operator.erase == plain.erase && operator.export == plain.export);
        assert(operator.footprint == operator.read && !plain.footprint);
    }
}

/// GRANT-3: a grant that denies access gives no right to any row or to its end, whatever else it says.
fn a_denial_gives_nothing(stated: Stated)
    requires
        stated.access is Deny,
{
    if let Ok(given) = give(stated) {
        proof {
            assert(!holds_of(Contradiction::EraseDenied, stated));
            assert(!holds_of(Contradiction::ExportUnread, stated));
        }
        assert(!given.read && !given.write && !given.handoff && !given.footprint);
        assert(!given.protected && !given.erase && !given.export);
    }
}

/// GRANT-4: a grant without a contradiction is taken, so no refusal is for nothing.
fn a_plain_grant_is_taken(access: Access, all_labels: bool) -> (out: Result<Given, Contradiction>)
    ensures
        out is Ok,
{
    let out = give(Stated {
        access, all_labels, read_labels: false, write_labels: false, control: false, erase: false, export: false,
    });
    proof {
        if let Err(why) = out {
            assert(holds_of(why, Stated {
                access, all_labels, read_labels: false, write_labels: false, control: false, erase: false, export: false,
            }));
        }
    }
    out
}

}
