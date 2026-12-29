//! Reply admission before Prost can discard fields.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: wire_reply
pub(super) enum FieldRefusal<D> {
    UnreadAnswer(D),
    InvalidArgument(D),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if missing_field { FieldRefusal::UnreadAnswer(detail) } else { FieldRefusal::InvalidArgument(detail) },
))]
// lean-link: wire_reply = RTDB.Read.WireReply.fieldRefusal
pub(super) fn field_refusal<D>(missing_field: bool, detail: D) -> FieldRefusal<D> {
    if missing_field { FieldRefusal::UnreadAnswer(detail) } else { FieldRefusal::InvalidArgument(detail) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: wire_reply
pub(super) enum Admission<T, E> {
    Decode(T),
    Refused(E),
    OverBudget,
}

/// Only an affordable, successfully walked frame reaches the decoder.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match checked {
        Err(reason) => Admission::Refused(reason),
        Ok(affordable) => if affordable { Admission::Decode(frame) } else { Admission::OverBudget },
    },
))]
// lean-link: wire_reply = RTDB.Read.WireReply.admitFrame
pub(super) fn admit_frame<T, E>(frame: T, checked: Result<bool, E>) -> Admission<T, E> {
    match checked {
        Err(status) => Admission::Refused(status),
        Ok(false) => Admission::OverBudget,
        Ok(true) => Admission::Decode(frame),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_missing_field_marks_the_answer_unread() {
        assert!(matches!(field_refusal(true, 7), FieldRefusal::UnreadAnswer(7)));
        assert!(matches!(field_refusal(false, 8), FieldRefusal::InvalidArgument(8)));
    }

    #[test]
    fn only_an_affordable_walk_releases_the_original_frame() {
        assert!(matches!(admit_frame(3, Err(9)), Admission::Refused(9)));
        assert!(matches!(admit_frame(3, Ok::<_, u8>(false)), Admission::OverBudget));
        assert!(matches!(admit_frame(3, Ok::<_, u8>(true)), Admission::Decode(3)));
    }
}
