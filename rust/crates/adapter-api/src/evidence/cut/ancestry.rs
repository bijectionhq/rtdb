//! Whether signed births show that an ancestor issued what a database answers for.
//!
//! A database answers for an erase of an ancestor that has ended. The caller asked one database and hears another name, so it
//! takes the name only from births that writers signed. Each birth passed here already verified under a writer that the cell
//! certified for its child. Verus area `erase_ancestry`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One signed birth: `child` began with the history of `source` through the position `through`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Birth {
    pub child: [u8; 16],
    pub source: [u8; 16],
    pub through: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whom the first `i` births lead to from `asked`.
pub open spec fn reached(asked: [u8; 16], births: Seq<Birth>, i: int) -> [u8; 16] {
    if i == 0 { asked } else { births[i - 1].source }
}

/// Whether birth `i` goes on from the one before, and its child still shares `position` with its source.
pub open spec fn goes_on(asked: [u8; 16], births: Seq<Birth>, position: u64, i: int) -> bool {
    births[i].child == reached(asked, births, i) && position <= births[i].through
}

pub open spec fn shown(asked: [u8; 16], births: Seq<Birth>, issuer: [u8; 16], position: u64) -> bool {
    &&& forall|i: int| 0 <= i < births.len() ==> #[trigger] goes_on(asked, births, position, i)
    &&& reached(asked, births, births.len() as int) == issuer
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*left == *right)))]
fn same(left: &[u8; 16], right: &[u8; 16]) -> bool {
    let same = *left == *right;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(*left =~= *right); } }
    same
}

/// Whether `births`, the nearest first, lead from the database `asked` to `issuer`, and `issuer` wrote `position` before each of
/// them. Without a birth only `asked` itself is the issuer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shown(asked, births@, issuer, position)))]
pub fn leads_to(asked: [u8; 16], births: &[Birth], issuer: [u8; 16], position: u64) -> bool {
    let mut at = asked;
    let mut passed = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            passed <= births@.len(),
            at == reached(asked, births@, passed as int),
            forall|i: int| 0 <= i < passed ==> #[trigger] goes_on(asked, births@, position, i),
        decreases births@.len() - passed,
    ))]
    while passed < births.len() {
        let birth = &births[passed];
        if !same(&birth.child, &at) || position > birth.through {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!goes_on(asked, births@, position, passed as int)); }
            return false;
        }
        at = birth.source;
        passed += 1;
    }
    same(&at, &issuer)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn births_lead_only_to_the_database_that_wrote_the_position() {
        let id = |id| [id; 16];
        let births = [
            Birth { child: id(1), source: id(2), through: 40 },
            Birth { child: id(2), source: id(3), through: 20 },
        ];
        assert!(leads_to(id(1), &births, id(3), 20));
        assert!(leads_to(id(1), &births[..1], id(2), 40));
        assert!(leads_to(id(1), &[], id(1), 7));
        assert!(!leads_to(id(1), &births, id(2), 20), "the last birth names the issuer");
        assert!(!leads_to(id(1), &births, id(3), 21), "the nearer ancestor wrote it");
        assert!(!leads_to(id(4), &births, id(3), 20), "births of another database");
        assert!(!leads_to(id(1), &[births[0], births[0]], id(2), 20), "a birth that does not go on from the one before");
        assert!(!leads_to(id(1), &[], id(2), 7), "a name without a birth");
    }
}
