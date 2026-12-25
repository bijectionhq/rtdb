//! Which erases an image names for one entry of its source's ledger.
//!
//! The entry goes with the region, and files of the source can still hold the rows that it names. So the image names every erase
//! whose rows the entry names: each erase that it resolves, the one that it continues, and otherwise its own.
//!
//! Verus area `image_names`. The caller leaves out an entry above the cut or above the mark, and an erase that has its receipt.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::answer::At;

/// What an entry says of itself.
#[derive(Clone, Copy)]
pub(super) struct Says<'a> {
    pub(super) own: At,
    /// It answers an erase operation of a typed submit. An erase of a native transaction has none.
    pub(super) has_operation: bool,
    /// It closed a unit.
    pub(super) closes: bool,
    pub(super) resolves: &'a [At],
    /// The erase whose rows it names in part. The entry that resolves that one can lie above the cut.
    pub(super) part_of: Option<At>,
}

/// The erases that the image names for one entry.
pub(super) struct Names {
    /// Its own erase, for which the replacement answers later.
    pub(super) own: bool,
    /// Its own erase is one of whole rows, which no replacement masks.
    pub(super) whole_rows: bool,
    /// Those that the replacement has to mask, and for which it keeps no record.
    pub(super) masked: Vec<At>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn for_another(says: Says<'_>) -> bool { says.resolves@.len() > 0 || says.part_of is Some }

/// The entry names rows that `erase` ended.
pub(super) open spec fn rows_of(says: Says<'_>, erase: At) -> bool {
    ||| says.resolves@.contains(erase)
    ||| says.part_of == Some(erase)
    ||| !for_another(says) && erase == says.own
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|erase: At| #[trigger] rows_of(says, erase) ==> out.masked@.contains(erase) || (out.own && erase == says.own),
        forall|i: int| 0 <= i < out.masked@.len() ==> rows_of(says, #[trigger] out.masked@[i]),
        out.own ==> says.has_operation && rows_of(says, says.own),
        out.whole_rows == (!for_another(says) && !says.closes),
))]
pub(super) fn names(says: Says<'_>) -> Names {
    let mut masked: Vec<At> = Vec::new();
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= says.resolves@.len(), masked@.len() == next,
            forall|i: int| 0 <= i < next ==> #[trigger] masked@[i] == says.resolves@[i],
        decreases says.resolves@.len() - next,
    ))]
    while next < says.resolves.len() {
        masked.push(says.resolves[next]);
        next += 1;
    }
    if let Some(erase) = says.part_of { masked.push(erase); }
    let another = !masked.is_empty();
    if !another && !says.has_operation { masked.push(says.own); }
    #[cfg(verus_keep_ghost)]
    proof! {
        let resolved = says.resolves@;
        assert forall|erase: At| #[trigger] rows_of(says, erase)
            implies masked@.contains(erase) || (!another && says.has_operation && erase == says.own) by {
            if resolved.contains(erase) {
                let i = choose|i: int| 0 <= i < resolved.len() && resolved[i] == erase;
                assert(masked@[i] == erase);
            } else if says.part_of == Some(erase) {
                assert(masked@[resolved.len() as int] == erase);
            } else if !says.has_operation {
                assert(masked@[0] == erase);
            }
        }
        assert forall|i: int| 0 <= i < masked@.len() implies rows_of(says, #[trigger] masked@[i]) by {
            if i < resolved.len() { assert(resolved.contains(resolved[i])); }
        }
    }
    Names { own: !another && says.has_operation, whole_rows: !another && !says.closes, masked }
}

/// Whether an active ledger entry at `position` is carried by an image cut at `through` whose masking mark reached `acknowledged`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (position <= through && (acknowledged matches Some(ack) && position <= ack)),
))]
pub(super) fn should_include_position(position: u64, through: u64, acknowledged: Option<u64>) -> bool {
    match acknowledged {
        Some(ack) => position <= through && position <= ack,
        None => false,
    }
}

/// Whether the encoded open-erase payload fits within the configured byte budget `room`.
/// Used where the order of `own` positions is checked strictly ascending.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (prev < next)))]
pub(super) fn positions_ascending(prev: u64, next: u64) -> bool {
    prev < next
}

/// Whether a carried erase record names at least one operation and stores every hold as a digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (has_ordinals && all_holds_digested)))]
pub(super) fn carried_erase_valid(has_ordinals: bool, all_holds_digested: bool) -> bool {
    has_ordinals && all_holds_digested
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: At = At { issuer: 7, position: 5 };
    const OTHER: At = At { issuer: 9, position: 3 };

    /// Unrun.
    #[test]
    fn every_erase_whose_rows_an_entry_names_is_named() {
        let named = |has_operation, closes, resolves: &[At], part_of| {
            let names = names(Says { own: OWN, has_operation, closes, resolves, part_of });
            (names.own, names.whole_rows, names.masked.iter().map(|at| (at.issuer, at.position)).collect::<Vec<_>>())
        };
        assert_eq!(named(true, true, &[], None), (true, false, vec![]));
        assert_eq!(named(true, false, &[], None), (true, true, vec![]));
        assert_eq!(named(false, false, &[], None), (false, true, vec![(7, 5)]), "an erase of a native transaction");
        assert_eq!(named(false, true, &[OTHER], None), (false, false, vec![(9, 3)]));
        assert_eq!(named(false, false, &[], Some(OTHER)), (false, false, vec![(9, 3)]), "a part");
    }
}
