//! The bytes of a restore opening: a version byte, the 32 bytes of its salt, and the canonical control fields.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn written(version: u8, salt: Seq<u8>, fields: Seq<u8>) -> Seq<u8> {
    seq![version] + salt + fields
}

/// Whether `bytes` have the version and a whole salt. The fields after them have their own reader.
pub open spec fn opens(bytes: Seq<u8>, version: u8) -> bool {
    bytes.len() >= 33 && bytes[0] == version
}

}

/// The bytes that an opening takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fields + 33 <= usize::MAX { fields + 33 } else { usize::MAX as int },
))]
pub(super) fn opening_len(fields: usize) -> usize {
    if fields <= usize::MAX - 33 { fields + 33 } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == written(version, salt@, fields@)))]
pub(super) fn opening_bytes(version: u8, salt: &[u8; 32], fields: &[u8]) -> Vec<u8> {
    let mut bytes: Vec<u8> = Vec::with_capacity(opening_len(fields.len()));
    bytes.push(version);
    bytes.extend_from_slice(salt.as_slice());
    bytes.extend_from_slice(fields);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= written(version, salt@, fields@)); }
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> opens(bytes@, version)))]
pub(super) fn has_opening(bytes: &[u8], version: u8) -> bool {
    bytes.len() >= 33 && bytes[0] == version
}

/// The salt behind the version byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires head@.len() == 33,
    ensures out@ == head@.subrange(1, 33),
))]
fn salt_of(head: &[u8]) -> [u8; 32] {
    let salt = [
        head[1], head[2], head[3], head[4], head[5], head[6], head[7], head[8],
        head[9], head[10], head[11], head[12], head[13], head[14], head[15], head[16],
        head[17], head[18], head[19], head[20], head[21], head[22], head[23], head[24],
        head[25], head[26], head[27], head[28], head[29], head[30], head[31], head[32],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(salt@ =~= head@.subrange(1, 33)); }
    salt
}

/// The salt and the bytes of the control fields. Nothing where the version is another one or the salt is not whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> opens(bytes@, version),
        out matches Some(parts) ==> bytes@ == written(version, parts.0@, parts.1@),
))]
pub(super) fn opened(bytes: &[u8], version: u8) -> Option<([u8; 32], &[u8])> {
    if !has_opening(bytes, version) { return None; }
    let (head, fields) = bytes.split_at(33);
    let salt = salt_of(head);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(head@[0] == version);
        assert(bytes@ =~= written(version, salt@, fields@));
    }
    Some((salt, fields))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_opening_reads_back_and_one_of_another_version_or_without_a_whole_salt_does_not() {
        let salt: [u8; 32] = std::array::from_fn(|at| at as u8 + 7);
        let bytes = opening_bytes(4, &salt, b"fields");
        assert_eq!(bytes.len(), opening_len(6));
        assert_eq!(opened(&bytes, 4), Some((salt, b"fields".as_slice())));
        assert_eq!(opened(&bytes[..33], 4), Some((salt, [].as_slice())));
        assert_eq!(opened(&bytes[..32], 4), None);
        assert_eq!(opened(&bytes, 3), None);
        assert_eq!(opened(&[], 4), None);
    }
}
