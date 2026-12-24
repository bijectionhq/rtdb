//! Whether a caller may write a row under the label that governs it.
//!
//! This is the one answer about write labels, for the judge and for a native transaction. A label authorizes a write where it
//! is not empty and the caller's scope admits it. A caller that may write every label may also write a row that states none.
//! The Verus area is `write_gate`.

#![allow(unexpected_cfgs, clippy::len_zero)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a write changes in a table.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Written<'a> {
    /// The table declares no label.
    Open,
    /// A row with this label, or with none.
    Row(Option<&'a [u8]>),
    /// Every row of the table.
    EveryRow,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The label is not empty, and `admits` gave this answer for it.
pub open spec fn answered<F: Fn(&[u8]) -> bool>(label: Option<&[u8]>, admits: F, answer: bool) -> bool {
    match label {
        Some(bytes) => bytes@.len() > 0 && call_ensures(admits, (bytes,), answer),
        None => false,
    }
}

/// The label can authorize nothing, whatever the scope is.
pub open spec fn states_nothing(label: Option<&[u8]>) -> bool {
    match label { Some(bytes) => bytes@.len() == 0, None => true }
}

pub open spec fn label_of<'a>(written: Written<'a>) -> Option<&'a [u8]> {
    match written { Written::Row(label) => label, _ => None }
}

}

/// Whether the label authorizes a write. Without a label, or with an empty one, nothing does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|bytes: &[u8]| #[trigger] call_requires(admits, (bytes,)),
    ensures
        out ==> answered(label, admits, true),
        !out ==> states_nothing(label) || answered(label, admits, false),
))]
pub fn authorized<F: Fn(&[u8]) -> bool>(label: Option<&[u8]>, admits: F) -> bool {
    match label {
        Some(bytes) => if bytes.len() == 0 { false } else { admits(bytes) },
        None => false,
    }
}

/// Whether the caller may change what is written. `every` says that the caller may write every label.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|bytes: &[u8]| #[trigger] call_requires(admits, (bytes,)),
    ensures
        out ==> written is Open || every || answered(label_of(written), admits, true),
        !out ==> !(written is Open) && !every
            && (states_nothing(label_of(written)) || answered(label_of(written), admits, false)),
))]
pub fn may_change<F: Fn(&[u8]) -> bool>(written: Written<'_>, every: bool, admits: F) -> bool {
    match written {
        Written::Open => true,
        Written::Row(label) => if every { true } else { authorized(label, admits) },
        Written::EveryRow => every,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scoped_caller_writes_only_a_row_that_states_a_label_of_its_scope() {
        let team = |label: &[u8]| label == b"team" || label.is_empty();
        assert!(may_change(Written::Row(Some(b"team")), false, team));
        for label in [None, Some(b"".as_slice()), Some(b"other".as_slice())] {
            assert!(!authorized(label, team));
            assert!(!may_change(Written::Row(label), false, team));
            assert!(may_change(Written::Row(label), true, team));
        }
        assert!(!may_change(Written::EveryRow, false, team) && may_change(Written::EveryRow, true, team));
        assert!(may_change(Written::Open, false, |_| false));
    }
}
