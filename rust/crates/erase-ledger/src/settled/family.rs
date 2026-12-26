//! What the review of an erase asks of the databases that joined the family after its receipt.
//!
//! The receipt is final and counts the family of its time. A fork that registers later is in none of its records, so it answers
//! by its birth, or by its end. Were it asked for a place in the receipt, one such fork would hold this erase and every later one
//! for ever, also after its own end.
//!
//! That a birth is proven, that an end is recorded, and that the images of each of them are read afterwards, stays with the caller.
//!
//! Verus area `settled_erases`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A database of the family that the receipt does not count.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
// lean-link: settled_family
pub struct Joined {
    /// Its disposal is settled.
    pub ended: bool,
    /// The passes of the erase proved the root it was born on, and with it each later root.
    pub proven: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: settled_family
pub open spec fn answered(fork: Joined) -> bool { fork.ended || fork.proven }

// lean-link: settled_family = RTDB.Erase.SettledFamily.allMembers
pub open spec fn all_answered_spec(forks: Seq<Joined>) -> bool {
    forall|i: int| 0 <= i < forks.len() ==> answered(#[trigger] forks[i])
}

// lean-link: settled_family = RTDB.Erase.SettledFamily.rechecked
pub open spec fn second_reading_spec(forks: Seq<Joined>, forgets_times: bool) -> bool {
    if forgets_times { forks.len() == 0 } else { all_answered_spec(forks) }
}

}

/// Whether each database that joined can be read like one that the receipt counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == all_answered_spec(joined@),
        out == (forall|i: int| 0 <= i < joined@.len() ==> answered(#[trigger] joined@[i])),
))]
pub fn all_answered(joined: &[Joined]) -> bool {
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= joined@.len(),
            forall|i: int| 0 <= i < read ==> answered(#[trigger] joined@[i]),
        decreases joined@.len() - read,
    ))]
    while read < joined.len() {
        let fork = joined[read];
        if !fork.ended && !fork.proven { return false; }
        read += 1;
    }
    true
}

/// Whether the family, read again after the images, lets the review pass. `joined` holds the databases that the first reading
/// did not name. `forgets_times` says that the entry leaves with this review and names versions. Then a database that nobody asked
/// for its deadlines holds it, however clean its roots are: without the entry, a deadline that a named row set would count as ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == second_reading_spec(joined@, forgets_times),
        out == (if forgets_times { joined@.len() == 0 } else {
            forall|i: int| 0 <= i < joined@.len() ==> answered(#[trigger] joined@[i])
        }),
))]
pub fn second_reading(joined: &[Joined], forgets_times: bool) -> bool {
    if forgets_times { joined.len() == 0 } else { all_answered(joined) }
}

/// What a database of the family says of the rows that an entry names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: settled_family
pub enum NamedDeadlines {
    /// It has no deadline of one of them.
    Free,
    /// It has one, or an append that nobody decided yet may add one.
    Held,
    /// It has no head yet, so nobody can say what it will be born with.
    NotKnown,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: settled_family = RTDB.Erase.SettledFamily.admits
pub open spec fn deadline_passes_spec(said: Option<NamedDeadlines>, forgets_times: bool) -> bool {
    match said {
        None => true,
        Some(answer) => answer is Free || (!forgets_times && answer is NotKnown),
    }
}
}

/// Whether a database lets an entry pass that names versions. `said` is none for one whose disposal is settled: it needs no
/// answer, so a database that never got a head holds nothing once its failed birth ended. `forgets_times` says that the entry
/// leaves with this review. Then nobody reads its times again, and "not known" waits. For the record alone it does not: the
/// entry stays in the bucket, and whoever asks for a deadline reads it there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == deadline_passes_spec(said, forgets_times),
        said is None ==> out,
        said is Some && out && forgets_times ==> said->0 is Free,
        said is Some && said->0 is Held ==> !out,
        !out ==> said is Some && (said->0 is Held || (forgets_times && said->0 is NotKnown)),
))]
pub fn deadline_passes(said: Option<NamedDeadlines>, forgets_times: bool) -> bool {
    match said {
        None | Some(NamedDeadlines::Free) => true,
        Some(NamedDeadlines::Held) => false,
        Some(NamedDeadlines::NotKnown) => !forgets_times,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_proven_birth_cannot_replace_the_missing_deadline_read() {
        let born = Joined { ended: false, proven: true };
        let unknown = Joined { ended: false, proven: false };
        assert!(second_reading(&[born], false));
        assert!(!second_reading(&[born], true));
        assert!(!second_reading(&[unknown, born], false));
        assert!(!second_reading(&[born, unknown], false));
        assert!(second_reading(&[], true));
        assert!(deadline_passes(Some(NamedDeadlines::NotKnown), false));
        assert!(!deadline_passes(Some(NamedDeadlines::NotKnown), true));
        assert!(!deadline_passes(Some(NamedDeadlines::Held), false));
        assert!(deadline_passes(None, true));
    }
}
