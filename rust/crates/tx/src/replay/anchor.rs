#![allow(unexpected_cfgs)]

//! Compare the first frame of a warm read with the applied tip. A known
//! digest settles the comparison. Otherwise the decoder must identify the
//! epoch, record and sections at that same position.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: fold = RTDB.Recovery.Tail.anchorMatches
pub(super) open spec fn anchor_matches(
    applied: u64, position: u64, digest: Option<bool>, held_epoch: u64, read_epoch: u64,
    same_record: bool, same_sections: bool,
) -> bool {
    applied == position && match digest {
        Some(equal) => equal,
        None => held_epoch == read_epoch && same_record && same_sections,
    }
}

// lean-link: checkpoint_readback = RTDB.Recovery.CheckpointReadback.digestMatch
pub(super) open spec fn digest_match(held: Option<[u8; 32]>, observed: [u8; 32]) -> Option<bool> {
    match held {
        Some(previous) => Some(previous@ == observed@),
        None => None,
    }
}

}

/// Return the digest of precisely the accepted bytes so the next warm read
/// can use it without hashing the same frame a second time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(decoded): Ghost<Result<(u64, bool, bool), E>>
    requires
        applied == position && held is None ==> decode.requires(()),
        applied == position && held is None ==> forall |value: Result<(u64, bool, bool), E>|
            #[trigger] decode.ensures((), value) ==> value == decoded,
    ensures
        out == match decoded {
            Ok((epoch, record, sections)) =>
                if anchor_matches(applied, position, digest_match(held, observed), held_epoch, epoch, record, sections) {
                    Ok(Some(observed))
                } else {
                    Ok(None)
                },
            Err(error) =>
                if applied != position { Ok(None) }
                else if held is None { Err(error) }
                else if digest_match(held, observed) == Some(true) { Ok(Some(observed)) }
                else { Ok(None) },
        },
))]
pub(super) fn readback<E, D>(
    applied: u64, position: u64, held_epoch: u64, held: Option<[u8; 32]>, observed: [u8; 32], decode: D,
) -> Result<Option<[u8; 32]>, E>
where
    D: Fn() -> Result<(u64, bool, bool), E>,
{
    if position != applied {
        return Ok(None);
    }
    if let Some(previous) = held {
        let equal = previous == observed;
        #[cfg(verus_keep_ghost)]
        proof! {
            if equal { assert(previous@ =~= observed@); }
        }
        return Ok(if equal { Some(observed) } else { None });
    }
    let response = decode();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(decode.ensures((), response));
        assert(response == decoded);
    }
    match response {
        Err(error) => Err(error),
        Ok((epoch, record, sections)) if epoch == held_epoch && record && sections => Ok(Some(observed)),
        Ok(_) => Ok(None),
    }
}
