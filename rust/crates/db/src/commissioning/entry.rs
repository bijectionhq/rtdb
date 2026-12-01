#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LEGACY_ENVELOPE: u8 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const COMMISSIONED_ENVELOPE: u8 = 2;

pub enum EntryError {
    Invalid,
    Scope,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn encoded_epoch(bytes: Seq<u8>) -> u64 {
        ((bytes[1] as u64) << 56u64) | ((bytes[2] as u64) << 48u64)
            | ((bytes[3] as u64) << 40u64) | ((bytes[4] as u64) << 32u64)
            | ((bytes[5] as u64) << 24u64) | ((bytes[6] as u64) << 16u64)
            | ((bytes[7] as u64) << 8u64) | (bytes[8] as u64)
    }

    pub open spec fn decoded(scope: Option<[u8; 32]>, bytes: Seq<u8>) -> Result<(u64, Seq<u8>), EntryError> {
        let epoch = encoded_epoch(bytes);
        if bytes.len() < 9 || epoch == 0 {
            Err(EntryError::Invalid)
        } else {
            match (bytes[0], scope) {
                (LEGACY_ENVELOPE, None) => Ok((epoch, bytes.skip(9))),
                (COMMISSIONED_ENVELOPE, Some(expected)) => {
                    if bytes.len() < 41 {
                        Err(EntryError::Invalid)
                    } else if bytes.subrange(9, 41) != expected@ {
                        Err(EntryError::Scope)
                    } else {
                        Ok((epoch, bytes.skip(41)))
                    }
                }
                (LEGACY_ENVELOPE, Some(_)) | (COMMISSIONED_ENVELOPE, None) => Err(EntryError::Scope),
                _ => Err(EntryError::Invalid),
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok((epoch, record)) => decoded(scope, bytes@) == Ok((epoch, record@)),
        Err(error) => decoded(scope, bytes@) == Err(error),
    },
))]
pub(super) fn split(scope: Option<[u8; 32]>, bytes: &[u8]) -> Result<(u64, &[u8]), EntryError> {
    if bytes.len() < 9 {
        return Err(EntryError::Invalid);
    }
    let epoch = ((bytes[1] as u64) << 56u64) | ((bytes[2] as u64) << 48u64)
        | ((bytes[3] as u64) << 40u64) | ((bytes[4] as u64) << 32u64)
        | ((bytes[5] as u64) << 24u64) | ((bytes[6] as u64) << 16u64)
        | ((bytes[7] as u64) << 8u64) | (bytes[8] as u64);
    #[cfg(verus_keep_ghost)]
    proof! { assert(epoch == encoded_epoch(bytes@)); };
    if epoch == 0 {
        return Err(EntryError::Invalid);
    }
    match (bytes[0], scope) {
        (LEGACY_ENVELOPE, None) => {
            let record = &bytes[9..];
            #[cfg(verus_keep_ghost)]
            proof! { assert(decoded(scope, bytes@) == Ok((epoch, record@))); };
            Ok((epoch, record))
        }
        (COMMISSIONED_ENVELOPE, Some(expected)) => {
            if bytes.len() < 41 {
                return Err(EntryError::Invalid);
            }
            let expected_scope: &[u8] = &expected;
            let recorded_scope = &bytes[9..41];
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(expected_scope@ == expected@);
                assert(recorded_scope@ == bytes@.subrange(9, 41));
            };
            if recorded_scope != expected_scope {
                return Err(EntryError::Scope);
            }
            let record = &bytes[41..];
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(recorded_scope@ =~= expected_scope@);
                assert(decoded(scope, bytes@) == Ok((epoch, record@)));
            };
            Ok((epoch, record))
        }
        (LEGACY_ENVELOPE, Some(_)) | (COMMISSIONED_ENVELOPE, None) => Err(EntryError::Scope),
        _ => Err(EntryError::Invalid),
    }
}
