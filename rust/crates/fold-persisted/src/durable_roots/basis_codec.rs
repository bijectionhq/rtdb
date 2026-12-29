//! The stored form of the basis beside a root object's reference bytes: one tag, then the cut that it names.

use rtdb_storage_encoding::coord::Lsn;
use uuid::Uuid;

use super::{RootBasis, RootCut};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod basis_codec_step;
use basis_codec_step::{Stated, cut_fields, stated_by, tag_of};

pub(super) fn bytes(basis: &RootBasis) -> Vec<u8> {
    let (stated, cut) = match basis {
        RootBasis::Empty => (Stated::Empty, None),
        RootBasis::Own(cut) => (Stated::Own, Some(cut)),
        RootBasis::Fork { parent } => (Stated::Fork, Some(parent)),
    };
    let mut out = vec![tag_of(stated)];
    if let Some(cut) = cut {
        out.extend_from_slice(cut.database.as_bytes());
        out.extend_from_slice(&cut.through.0.to_be_bytes());
        out.extend_from_slice(&cut.digest);
    }
    out
}

/// The basis that is exactly `bytes`.
pub(super) fn read(bytes: &[u8]) -> Option<RootBasis> {
    let (tag, rest) = bytes.split_first()?;
    Some(match stated_by(*tag, rest.len())? {
        Stated::Empty => RootBasis::Empty,
        Stated::Own => RootBasis::Own(cut(rest)?),
        Stated::Fork => RootBasis::Fork { parent: cut(rest)? },
    })
}

fn cut(bytes: &[u8]) -> Option<RootCut> {
    let (database, through, digest) = cut_fields(bytes)?;
    Some(RootCut {
        database: Uuid::from_bytes(database.try_into().ok()?),
        through: Lsn(u64::from_be_bytes(through.try_into().ok()?)),
        digest: digest.try_into().ok()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cut_uses_exactly_the_three_wire_fields() {
        let bytes = [0u8; 57];
        assert_eq!(cut_fields(&bytes[..55]), None);
        assert_eq!(cut_fields(&bytes), None);
        let payload = [[1u8; 16].as_slice(), &[2; 8], &[3; 32]].concat();
        assert_eq!(cut_fields(&payload), Some((&payload[..16], &payload[16..24], &payload[24..])));
    }

    #[test]
    fn a_basis_reads_back_and_one_with_other_bytes_is_refused() {
        let cut = RootCut { database: Uuid::from_u128(1), through: Lsn(7), digest: [3; 32] };
        for basis in [RootBasis::Empty, RootBasis::Own(cut), RootBasis::Fork { parent: cut }] {
            let stored = bytes(&basis);
            assert_eq!(read(&stored), Some(basis));
            assert_eq!(read(&stored[..stored.len() - 1]), None);
            assert_eq!(read(&[&stored[..], &[0]].concat()), None);
        }
        assert_eq!(read(&[&[3][..], &[0; 56]].concat()), None);
    }
}
