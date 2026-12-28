//! A second read may replace a decoder refusal only with a row and evidence of the damage.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::time::EventOp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Keep the original refusal for a reader that needs the recovered document.
/// A failed retry and a retry that identifies no damaged cell both leave that refusal in force.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> (retry matches Some((_, Some(_)))),
    out matches Ok((event, mark, original)) ==> retry == Some((event, Some(mark))) && original == refusal,
    out matches Err(original) ==> original == refusal,
))]
pub(crate) fn recover<T, C, E>(refusal: E, retry: Option<(T, Option<C>)>) -> Result<(T, C, E), E> {
    match retry {
        Some((event, Some(mark))) => Ok((event, mark, refusal)),
        Some((_, None)) | None => Err(refusal),
    }
}

/// The projected set is evidence only if at least one requested cell failed to decode.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> columns@.len() == 0,
    out matches Some(kept) ==> kept@ == columns@,
))]
pub(crate) fn projected<C>(columns: Vec<C>) -> Option<Vec<C>> {
    if columns.is_empty() { None } else { Some(columns) }
}

/// A shown put still needs its document. A hidden row leaves the mark for the visibility judgement to suppress.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> shown is None || shown == Some(EventOp::Put),
))]
pub(crate) fn keeps_mark(shown: Option<EventOp>) -> bool {
    match shown {
        None | Some(EventOp::Put) => true,
        Some(EventOp::Delete | EventOp::Erase | EventOp::Redacted) => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_recovery_has_the_affected_columns_and_the_original_refusal() {
        assert_eq!(recover::<u8, u8, _>("bad", None), Err("bad"));
        assert_eq!(recover("bad", Some((4, projected(Vec::<u8>::new())))), Err("bad"));
        assert_eq!(recover("bad", Some((4, projected(vec![3, 1])))), Ok((4, vec![3, 1], "bad")));
        assert!(keeps_mark(None));
        assert!(keeps_mark(Some(EventOp::Put)));
        for op in [EventOp::Delete, EventOp::Erase, EventOp::Redacted] {
            assert!(!keeps_mark(Some(op)));
        }
    }
}
