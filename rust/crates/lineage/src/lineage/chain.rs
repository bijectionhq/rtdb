//! Which databases' erase ledgers a database reads: itself, its ancestors, and every database that a declared loss joins
//! to one of these.
//!
//! A chain that is short hides nothing by itself: the reader serves rows that an acknowledged erase took. So a register
//! that should be there and is not, or that contradicts the listing that led to it, refuses the chain, and the chain is
//! closed under every link that was read. `verification/verus/lineage_chain` mounts this file. Its law is
//! `RTDB.System.Compose.LineageChain`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a register says of the loss it was read for.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Loss {
    /// The loss joins the two databases.
    Joins,
    /// It does not, or no longer: the successor's id is spent.
    None,
    /// The lost database lists a successor whose register does not record that birth. The register is written first.
    Broken,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A register that a linked child or a fold's ancestor proves was written, and that is not there.
// lean-link: lineage_chain = RTDB.System.Compose.LineageChain.isMissing
pub open spec fn missing(needed: bool, present: bool) -> bool { needed && !present }

/// A database that another one of this storage domain bore: its fold records an ancestor, or it succeeds a loss that was
/// not declared `abroad`.
// lean-link: lineage_chain = RTDB.System.Compose.LineageChain.bornHere
pub open spec fn born_here(ancestors: bool, succeeds: bool, abroad: bool) -> bool { ancestors || (succeeds && !abroad) }

/// The register of a database that another one leads to has to record its birth, unless its birth record says that it
/// founded its family, or came with it from another Cell and has no ancestor.
// lean-link: lineage_chain = RTDB.System.Compose.LineageChain.bornAbove
pub open spec fn born_above(ancestors: bool, founded: bool, abroad: bool) -> bool { born_here(ancestors, !founded, abroad) }

/// The successor's own register joins it to the lost database.
// lean-link: lineage_chain = RTDB.System.Compose.LineageChain.joinsBy
pub open spec fn joins(spent: bool, recorded: bool) -> bool { recorded && !spent }

/// The listing names a living successor that records no such birth.
// lean-link: lineage_chain = RTDB.System.Compose.LineageChain.isBroken
pub open spec fn broken(listed: bool, spent: bool, recorded: bool) -> bool { listed && !spent && !recorded }

/// `id` is the database or in its chain.
pub open spec fn knows(database: u128, chain: Seq<u128>, id: u128) -> bool { id == database || chain.contains(id) }

pub open spec fn touches(database: u128, chain: Seq<u128>, link: (u128, u128)) -> bool {
    knows(database, chain, link.0) || knows(database, chain, link.1)
}

/// The link waits, or the chain has both its ends.
pub open spec fn settled(database: u128, chain: Seq<u128>, rest: Seq<(u128, u128)>, link: (u128, u128)) -> bool {
    rest.contains(link) || (knows(database, chain, link.0) && knows(database, chain, link.1))
}

proof fn pushed(chain: Seq<u128>, id: u128)
    ensures
        chain.push(id).contains(id),
        forall|other: u128| chain.contains(other) ==> #[trigger] chain.push(id).contains(other),
{
    assert(chain.push(id)[chain.len() as int] == id);
    assert forall|other: u128| chain.contains(other) implies #[trigger] chain.push(id).contains(other) by {
        let i = choose|i: int| 0 <= i < chain.len() && chain[i] == other;
        assert(chain.push(id)[i] == other);
    }
}

proof fn removed(rest: Seq<(u128, u128)>, at: int)
    requires 0 <= at < rest.len(),
    ensures
        forall|link: (u128, u128)| #[trigger] rest.contains(link) ==> link == rest[at] || rest.remove(at).contains(link),
        forall|link: (u128, u128)| #[trigger] rest.remove(at).contains(link) ==> rest.contains(link),
{
    assert forall|link: (u128, u128)| #[trigger] rest.contains(link)
        implies link == rest[at] || rest.remove(at).contains(link) by {
        let i = choose|i: int| 0 <= i < rest.len() && rest[i] == link;
        if i < at { assert(rest.remove(at)[i] == link); }
        if i > at { assert(rest.remove(at)[i - 1] == link); }
    }
    assert forall|link: (u128, u128)| #[trigger] rest.remove(at).contains(link) implies rest.contains(link) by {
        let i = choose|i: int| 0 <= i < rest.remove(at).len() && rest.remove(at)[i] == link;
        if i < at { assert(rest[i] == link); } else { assert(rest[i + 1] == link); }
    }
}

}

/// Whether a chain has to be refused for a register that is not there. `needed` is whether something proves that it was
/// written: a founder that nothing joins has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == missing(needed, present)))]
pub fn is_missing(needed: bool, present: bool) -> bool { needed && !present }

/// Whether the register of a database must record its birth. A successor of an empty database has no ancestor, so its
/// fold's word that it succeeds a loss is all that tells it from a founder. A regional replacement says the same of a
/// loss that another Cell declared, and has no register.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == born_here(ancestors, succeeds, abroad)))]
pub fn is_born_here(ancestors: bool, succeeds: bool, abroad: bool) -> bool { ancestors || (succeeds && !abroad) }

/// [`is_born_here`] for a database that was reached from another one: an ancestor, or the lost database of a loss. Its fold is
/// not at hand, so its birth record decides (`founded`, `abroad`). One without a birth record is not taken for a founder.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == born_above(ancestors, founded, abroad)))]
pub fn is_born_above(ancestors: bool, founded: bool, abroad: bool) -> bool { is_born_here(ancestors, !founded, abroad) }

/// Whether a loss joins a successor to the lost database, by the successor's register: `spent` is whether its id is
/// spent, `recorded` whether it records that birth, and `listed` whether the lost database's listing led to it. A link
/// that the listing does not show is followed all the same, since the register is written first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Joins) == joins(spent, recorded),
    (out is Broken) == broken(listed, spent, recorded),
))]
pub fn loss(listed: bool, spent: bool, recorded: bool) -> Loss {
    if spent {
        Loss::None
    } else if recorded {
        Loss::Joins
    } else if listed {
        Loss::Broken
    } else {
        Loss::None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == knows(database, chain@, id)))]
fn known(database: u128, chain: &[u128], id: u128) -> bool {
    if id == database { return true; }
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= chain@.len(), id != database, forall|j: int| 0 <= j < i ==> (#[trigger] chain@[j]) != id,
        decreases chain@.len() - i,
    ))]
    while i < chain.len() {
        if chain[i] == id { return true; }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    knows(database, final(chain)@, id),
    forall|other: u128| #[trigger] knows(database, old(chain)@, other) ==> knows(database, final(chain)@, other),
))]
fn add(database: u128, chain: &mut Vec<u128>, id: u128) {
    if !known(database, chain.as_slice(), id) {
        #[cfg(verus_keep_ghost)]
        proof! { pushed(chain@, id); }
        chain.push(id);
    }
}

/// The first link that waits with an end in the chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(at) => at < rest@.len() && touches(database, chain@, rest@[at as int]),
    None => forall|j: int| 0 <= j < rest@.len() ==> !touches(database, chain@, #[trigger] rest@[j]),
}))]
fn touching(database: u128, chain: &[u128], rest: &[(u128, u128)]) -> Option<usize> {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= rest@.len(), forall|j: int| 0 <= j < i ==> !touches(database, chain@, #[trigger] rest@[j]),
        decreases rest@.len() - i,
    ))]
    while i < rest.len() {
        let (lost, successor) = rest[i];
        if known(database, chain, lost) || known(database, chain, successor) { return Some(i); }
        i += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(link =>
    requires at < old(rest)@.len(),
    ensures
        final(rest)@.len() + 1 == old(rest)@.len(),
        forall|other: (u128, u128)| #[trigger] old(rest)@.contains(other) ==> other == link || final(rest)@.contains(other),
))]
fn take(rest: &mut Vec<(u128, u128)>, at: usize) -> (u128, u128) {
    #[cfg(verus_keep_ghost)]
    proof! { removed(rest@, at as int); }
    rest.remove(at)
}

/// Adds both ends of every link that the chain touches, until it touches none that waits.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    forall|id: u128| #[trigger] knows(database, old(chain)@, id) ==> knows(database, final(chain)@, id),
    forall|link: (u128, u128)| #[trigger] old(rest)@.contains(link)
        ==> settled(database, final(chain)@, final(rest)@, link),
    forall|link: (u128, u128)| #[trigger] final(rest)@.contains(link) ==> !touches(database, final(chain)@, link),
))]
fn grow(database: u128, chain: &mut Vec<u128>, rest: &mut Vec<(u128, u128)>) {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|id: u128| #[trigger] knows(database, old(chain)@, id) ==> knows(database, chain@, id),
            forall|link: (u128, u128)| #[trigger] old(rest)@.contains(link) ==> settled(database, chain@, rest@, link),
        decreases rest@.len(),
    ))]
    loop {
        match touching(database, chain.as_slice(), rest.as_slice()) {
            None => return,
            Some(at) => {
                let (lost, successor) = take(rest, at);
                add(database, chain, lost);
                add(database, chain, successor);
            }
        }
    }
}

/// The chain of `database` without itself: its ancestors in their order, each followed by the databases that a loss of
/// `rest` joins to it, however many losses away. It has both ends of a link or neither.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|i: int| 0 <= i < ancestors@.len() ==> knows(database, out@, #[trigger] ancestors@[i]),
    forall|link: (u128, u128)| #[trigger] old(rest)@.contains(link)
        ==> (knows(database, out@, link.0) <==> knows(database, out@, link.1)),
))]
pub fn closure(database: u128, ancestors: &[u128], rest: &mut Vec<(u128, u128)>) -> Vec<u128> {
    let mut chain: Vec<u128> = Vec::new();
    grow(database, &mut chain, rest);
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= ancestors@.len(),
            forall|j: int| 0 <= j < i ==> knows(database, chain@, #[trigger] ancestors@[j]),
            forall|link: (u128, u128)| #[trigger] old(rest)@.contains(link) ==> settled(database, chain@, rest@, link),
            forall|link: (u128, u128)| #[trigger] rest@.contains(link) ==> !touches(database, chain@, link),
        decreases ancestors@.len() - i,
    ))]
    while i < ancestors.len() {
        add(database, &mut chain, ancestors[i]);
        grow(database, &mut chain, rest);
        i += 1;
    }
    chain
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chain_has_both_ends_of_every_link_it_touches() {
        let links = [(1, 2), (2, 3), (7, 8), (5, 6)];
        let of = |database, ancestors: &[u128]| closure(database, ancestors, &mut links.to_vec());
        assert_eq!(of(3, &[9]), [2, 1, 9], "the losses of the database come before its ancestors");
        assert_eq!(of(4, &[1, 6]), [1, 2, 3, 6, 5]);
        assert_eq!(of(4, &[4, 1, 2]), [1, 2, 3]);
        assert!(of(4, &[]).is_empty());
    }

    #[test]
    fn a_successor_without_ancestors_is_no_founder_and_a_replacement_needs_no_register() {
        assert!(is_born_here(false, true, false));
        assert!(!is_born_here(false, true, true));
        assert!(!is_born_here(false, false, false));
        assert!(is_born_here(true, false, false));
        assert!(is_born_here(true, true, true), "a successor of a replacement lists the replacement");
    }

    #[test]
    fn a_database_above_is_a_founder_only_by_its_birth_record() {
        assert!(!is_born_above(false, true, false));
        assert!(!is_born_above(false, false, true), "a replacement");
        assert!(is_born_above(true, false, true), "a successor of a replacement");
        assert!(is_born_above(false, false, false), "a member of the family, or no birth record");
    }

    #[test]
    fn a_register_that_should_be_there_is_never_read_as_no_loss() {
        assert!(is_missing(true, false));
        assert!(!is_missing(false, false), "a founder that nothing joins has no register");
        assert!(!is_missing(true, true));
        assert_eq!(loss(true, false, false), Loss::Broken);
        assert_eq!(loss(false, false, true), Loss::Joins, "the register is written before the listing");
        assert_eq!(loss(true, true, true), Loss::None);
        assert_eq!(loss(false, false, false), Loss::None);
    }
}
