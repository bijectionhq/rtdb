//! An error code, its equality and the wire name bound to its kind in Verus area `error_codes`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::error::{Kind, public::Detail, same_kind::same_kind};
#[cfg(verus_keep_ghost)]
use crate::error::same_kind::{a_clone_is_of_one_kind, one_kind};

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
fn same_detail(left: Option<Detail>, right: Option<Detail>) -> bool {
    match (left, right) {
        (Some(a), Some(b)) => a == b,
        (None, None) => true,
        _ => false,
    }
}

/// An owner-declared error code bound to its `Kind` at declaration time.
/// A decoded anomaly holds its canonical public code. A Busy refusal may also carry
/// the producer's name for display and forwarding through another protocol.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Code {
    pub name: &'static str,
    pub kind: Kind,
    pub detail: Option<Detail>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn one_code(left: Code, right: Code) -> bool { left.name@ == right.name@ && left.detail == right.detail && one_kind(left.kind, right.kind) }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Code {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.name@ == name@, out.kind == kind, out.detail is None,
    ))]
    pub const fn new(name: &'static str, kind: Kind) -> Self {
        Self { name, kind, detail: None }
    }

    /// Whether both are one code: the same name, bound to the same kind.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_code(*self, *other)))]
    pub fn is(&self, other: &Code) -> bool {
        self.name == other.name && same_detail(self.detail, other.detail) && same_kind(&self.kind, &other.kind)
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures one_kind(*self, out.kind), out.detail is None, out.name@ == self.wire_spelling()))]
    pub fn code(&self) -> Code {
        let kind = self.clone();
        #[cfg(verus_keep_ghost)]
        proof! { a_clone_is_of_one_kind(*self, kind); }
        Code { name: self.name(), kind, detail: None }
    }
}

#[cfg(test)]
mod tests {
    use super::Code;
    use crate::error::{public, ConflictKind, Kind, NotFoundKind};

    #[test]
    fn a_code_is_among_those_that_name_its_kind_too() {
        const GONE: Code = Code::new("rtdb.test/gone", Kind::NotFound(NotFoundKind::NotFound));
        const TAKEN: Code = Code::new("rtdb.test/taken", Kind::Conflict(ConflictKind::Conflict));
        const NAMESAKE: Code = Code::new("rtdb.test/gone", Kind::Conflict(ConflictKind::Conflict));
        assert!(GONE.is_one_of(&[TAKEN, GONE]) && GONE.is_one_of(&[GONE, TAKEN]));
        assert!(!GONE.is_one_of(&[TAKEN, NAMESAKE]) && !GONE.is_one_of(&[]));
        let changed = public::HEAD_MOVED.named(TAKEN.name);
        let fenced = public::WRITER_EPOCH_STALE.named(TAKEN.name);
        assert_eq!(changed.kind, fenced.kind);
        assert!(!changed.is_one_of(&[fenced, TAKEN]));
    }
}
