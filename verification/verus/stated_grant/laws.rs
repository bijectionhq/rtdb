//! A configured database grant gives only the rights it states.

use super::stated_grant::*;
use vstd::prelude::*;

verus! {

/// GRANT-1. Erase comes from the explicit flag or ERASE access, and DENY rules it out.
fn only_erase_erases(stated: Stated) -> (erases: bool)
    ensures
        erases <==> (!(stated.access is Deny) && (stated.erase || stated.access is Erase)),
{
    match give(stated) {
        Ok(given) => {
            proof {
                assert(!holds_of(Contradiction::EraseDenied, stated));
            }
            given.erase
        }
        Err(_) => false,
    }
}

/// GRANT-2. Control preserves admission and adds exactly the footprint read for a reader.
fn control_adds_the_footprint_alone(stated: Stated)
    -> (out: (Result<Given, Contradiction>, Result<Given, Contradiction>))
    requires
        !stated.control,
    ensures
        match out {
            (Ok(plain), Ok(operator)) => {
                &&& operator.read == plain.read
                &&& operator.write == plain.write
                &&& operator.handoff == plain.handoff
                &&& operator.erase == plain.erase
                &&& operator.footprint == plain.read
                &&& !plain.footprint
            },
            (Err(why), Err(other)) => why == other,
            _ => false,
        },
{
    let controlled = Stated { control: true, ..stated };
    let plain = give(stated);
    let operator = give(controlled);
    proof {
        assert(plain is Ok ==> !holds_of(Contradiction::EraseDenied, stated));
        assert(operator is Ok ==> !holds_of(Contradiction::EraseDenied, controlled));
    }
    (plain, operator)
}

/// GRANT-3. DENY refuses an explicit erase request and otherwise gives no rights.
fn a_denial_gives_nothing(stated: Stated) -> (out: Result<Given, Contradiction>)
    requires
        stated.access is Deny,
    ensures
        out == if stated.erase {
            Err(Contradiction::EraseDenied)
        } else {
            Ok(Given { read: false, write: false, handoff: false, footprint: false, erase: false })
        },
{
    let denied = give(stated);
    proof {
        assert(denied is Ok ==> !holds_of(Contradiction::EraseDenied, stated));
    }
    denied
}

/// GRANT-4. Every grant without a contradiction is accepted.
fn a_plain_grant_is_taken(stated: Stated) -> (out: Result<Given, Contradiction>)
    requires
        !(stated.erase && stated.access is Deny),
    ensures
        out is Ok,
{
    give(stated)
}

}
