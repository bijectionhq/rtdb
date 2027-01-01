//! Decisions of the pass over held answers. The caller opens the evidence and binds its source cut.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only the issuer's own disposal can stand in for its walk without an image.
pub(super) enum Home {
    IssuerDisposal,
    CheckDisposal,
    Imaged,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Imaged <==> imaged,
        out is IssuerDisposal <==> (!imaged && issuer),
        out is CheckDisposal <==> (!imaged && !issuer),
))]
pub(super) fn home(imaged: bool, issuer: bool) -> Home {
    if imaged { Home::Imaged } else if issuer { Home::IssuerDisposal } else { Home::CheckDisposal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut == address)))]
pub(super) fn addressed(cut: u64, address: u64) -> bool { cut == address }

/// Missing evidence retires an answer. A failure to bind readable evidence fails the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (imaged && recorded) ==> call_requires(judge, ()),
    ensures
        (!imaged || !recorded) ==> out == Ok::<bool, E>(true),
        (imaged && recorded) ==> (call_ensures(judge, (), Some(out))
            || (call_ensures(judge, (), None::<Result<bool, E>>) && out == Ok::<bool, E>(true))),
        out != Ok::<bool, E>(true) ==> imaged && recorded && call_ensures(judge, (), Some(out)),
))]
pub(super) fn retire<E, F: FnOnce() -> Option<Result<bool, E>>>(imaged: bool, recorded: bool, judge: F) -> Result<bool, E> {
    if !imaged || !recorded { return Ok(true); }
    match judge() {
        None => Ok(true),
        Some(checked) => checked,
    }
}

/// The second reading of the scope must leave no unexplained birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (unproven == 0)))]
pub(super) fn complete(unproven: usize) -> bool { unproven == 0 }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_home_without_an_image_keeps_no_answer_and_a_failed_binding_blocks_settlement() {
        assert!(matches!(home(false, true), Home::IssuerDisposal));
        assert!(matches!(home(false, false), Home::CheckDisposal));
        assert!(matches!(home(true, true), Home::Imaged));
        assert!(!addressed(4, 5));
        assert_eq!(retire::<u8, _>(false, true, || unreachable!()), Ok(true));
        assert_eq!(retire::<u8, _>(true, false, || unreachable!()), Ok(true));
        assert_eq!(retire::<u8, _>(true, true, || None), Ok(true));
        assert_eq!(retire(true, true, || Some(Err(7u8))), Err(7));
        assert_eq!(retire::<u8, _>(true, true, || Some(Ok(false))), Ok(false));
        assert!(!complete(1));
        assert!(complete(0));
    }
}

/// Only a decoded answer whose embedded cut matches its address can supply evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match decoded {
        Ok((cut, answer)) => if cut == position { Some(answer) } else { None },
        Err(_) => None,
    }),
))]
pub(super) fn evidence_at<T, E>(decoded: Result<(u64, T), E>, position: u64) -> Option<T> {
    match decoded {
        Ok((cut, answer)) => if addressed(cut, position) { Some(answer) } else { None },
        Err(_) => None,
    }
}
