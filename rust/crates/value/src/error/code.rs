//! An error code, whether two are the same, and the code that a kind has of its own. Verus area `error_codes`, which
//! takes the equality and the clone that [`Kind`] derives for those of its values, and claims nothing of a kind's name.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::error::Kind;

/// An owner-declared error code bound to its `Kind` at declaration time.
/// A decoded anomaly's `Code` is its kind's own, [`Kind::code`]. A Busy refusal may also carry
/// the producer's name for display and forwarding through another protocol.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Code {
    pub name: &'static str,
    pub kind: Kind,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn one_code(left: Code, right: Code) -> bool { left.name@ == right.name@ && left.kind == right.kind }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Code {
    /// Whether both are one code: the same name, bound to the same kind.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_code(*self, *other)))]
    pub fn is(&self, other: &Code) -> bool {
        self.name == other.name && same_kind(&self.kind, &other.kind)
    }

    /// Whether it is one of `codes`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (exists|i: int| 0 <= i < codes@.len() && one_code(*self, #[trigger] codes@[i])),
    ))]
    pub fn is_one_of(&self, codes: &[Self]) -> bool {
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= codes@.len(),
                forall|i: int| 0 <= i < at ==> !one_code(*self, #[trigger] codes@[i]),
            decreases codes@.len() - at,
        ))]
        while at < codes.len() {
            if self.is(&codes[at]) { return true; }
            at += 1;
        }
        false
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kind {
    /// The code an anomaly decoded from its kind alone holds: the kind's own name, bound to the kind.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.kind == *self))]
    pub fn code(&self) -> Code {
        Code { name: self.name(), kind: self.clone() }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*left == *right)))]
pub(super) fn same_kind(left: &Kind, right: &Kind) -> bool {
    *left == *right
}

#[cfg(test)]
mod tests {
    use super::Code;
    use crate::error::{ConflictKind, Kind, NotFoundKind};

    #[test]
    fn a_code_is_among_those_that_name_its_kind_too() {
        const GONE: Code = Code::new("rtdb.test/gone", Kind::NotFound(NotFoundKind::NotFound));
        const TAKEN: Code = Code::new("rtdb.test/taken", Kind::Conflict(ConflictKind::Conflict));
        const NAMESAKE: Code = Code::new("rtdb.test/gone", Kind::Conflict(ConflictKind::Conflict));
        assert!(GONE.is_one_of(&[TAKEN, GONE]) && GONE.is_one_of(&[GONE, TAKEN]));
        assert!(!GONE.is_one_of(&[TAKEN, NAMESAKE]) && !GONE.is_one_of(&[]));
    }
}
