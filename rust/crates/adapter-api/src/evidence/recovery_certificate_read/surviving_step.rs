//! Whether the certificate that a surviving region reopened is the one that the
//! manifest of the lost Cell certified. The adapter decodes both into one form
//! and asks here.
#![allow(unexpected_cfgs)]

use super::certificate_step::same_bytes as eq_bytes;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One certified cut of a database. The manifest and the reopened reply each
/// give one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct CertifiedCut<'a> {
    pub certificate: &'a [u8],
    pub database: &'a [u8],
    pub version: u64,
    pub log_position: u64,
    pub time: i64,
    pub writer_epoch: u64,
    pub domain: &'a [u8],
    pub founder: &'a [u8],
    pub class: &'a [u8],
    pub format_epoch: u64,
    pub bucket_time: i64,
    pub bucket_start: i64,
    pub bucket_end: i64,
    pub bucket_expires: i64,
    pub escrow: u64,
    /// The region of each bucket key and its generation, in the signed order.
    pub keys: Vec<(&'a [u8], u64)>,
}

/// One revision of the head of a key family.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct FamilyHead<'a> {
    pub revision: u64,
    pub digest: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {
pub ghost struct CertifiedCutV {
    pub certificate: Seq<u8>,
    pub database: Seq<u8>,
    pub version: u64,
    pub log_position: u64,
    pub time: i64,
    pub writer_epoch: u64,
    pub domain: Seq<u8>,
    pub founder: Seq<u8>,
    pub class: Seq<u8>,
    pub format_epoch: u64,
    pub bucket_time: i64,
    pub bucket_start: i64,
    pub bucket_end: i64,
    pub bucket_expires: i64,
    pub escrow: u64,
    pub keys: Seq<(Seq<u8>, u64)>,
}

pub open spec fn keys_view(keys: Seq<(&[u8], u64)>) -> Seq<(Seq<u8>, u64)> {
    keys.map_values(|key: (&[u8], u64)| (key.0@, key.1))
}

impl View for CertifiedCut<'_> {
    type V = CertifiedCutV;

    open spec fn view(&self) -> CertifiedCutV {
        CertifiedCutV {
            certificate: self.certificate@, database: self.database@, version: self.version,
            log_position: self.log_position, time: self.time, writer_epoch: self.writer_epoch,
            domain: self.domain@, founder: self.founder@, class: self.class@, format_epoch: self.format_epoch,
            bucket_time: self.bucket_time, bucket_start: self.bucket_start, bucket_end: self.bucket_end,
            bucket_expires: self.bucket_expires, escrow: self.escrow, keys: keys_view(self.keys@),
        }
    }
}

/// `later` is `earlier`, or a newer revision of it.
pub open spec fn continues_spec(earlier: FamilyHead, later: FamilyHead) -> bool {
    &&& 0 < earlier.revision <= later.revision
    &&& later.revision == earlier.revision ==> later.digest@ == earlier.digest@
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (keys_view(left@) =~= keys_view(right@))))]
fn same_keys(left: &[(&[u8], u64)], right: &[(&[u8], u64)]) -> bool {
    if left.len() != right.len() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(keys_view(left@).len() != keys_view(right@).len()); }
        return false;
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= left@.len(),
            left@.len() == right@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] keys_view(left@)[i] == keys_view(right@)[i],
        decreases left@.len() - at,
    ))]
    while at < left.len() {
        if left[at].1 != right[at].1 || !eq_bytes(left[at].0, right[at].0) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(keys_view(left@)[at as int] != keys_view(right@)[at as int]); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether the reopened certificate says what the manifest does, field by field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
pub fn same_cut(left: &CertifiedCut<'_>, right: &CertifiedCut<'_>) -> bool {
    eq_bytes(left.certificate, right.certificate) && eq_bytes(left.database, right.database)
        && left.version == right.version && left.log_position == right.log_position
        && left.time == right.time && left.writer_epoch == right.writer_epoch
        && eq_bytes(left.domain, right.domain) && eq_bytes(left.founder, right.founder)
        && eq_bytes(left.class, right.class) && left.format_epoch == right.format_epoch
        && left.bucket_time == right.bucket_time && left.bucket_start == right.bucket_start
        && left.bucket_end == right.bucket_end && left.bucket_expires == right.bucket_expires
        && left.escrow == right.escrow && same_keys(left.keys.as_slice(), right.keys.as_slice())
}

/// Whether the reopened family head continues the certified one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == continues_spec(*earlier, *later)))]
pub fn family_continues(earlier: &FamilyHead<'_>, later: &FamilyHead<'_>) -> bool {
    earlier.revision > 0 && later.revision >= earlier.revision
        && (later.revision > earlier.revision || eq_bytes(later.digest, earlier.digest))
}

#[cfg(test)]
mod tests {
    use super::{CertifiedCut, FamilyHead, family_continues, same_cut};

    fn cut(version: u64, generation: u64) -> CertifiedCut<'static> {
        CertifiedCut {
            certificate: b"certificate", database: b"database", version, log_position: 9, time: 5, writer_epoch: 1,
            domain: b"domain", founder: b"founder", class: b"class", format_epoch: 1, bucket_time: 6, bucket_start: 0,
            bucket_end: 10, bucket_expires: 20, escrow: 2, keys: vec![(b"a".as_slice(), 1), (b"b".as_slice(), generation)],
        }
    }

    #[test]
    fn a_reopened_cut_is_the_certified_one() {
        assert!(same_cut(&cut(3, 2), &cut(3, 2)));
        assert!(!same_cut(&cut(3, 2), &cut(4, 2)) && !same_cut(&cut(3, 2), &cut(3, 1)));
    }

    #[test]
    fn a_family_head_only_moves_on() {
        let head = |revision, digest| FamilyHead { revision, digest };
        assert!(family_continues(&head(2, b"x"), &head(2, b"x")) && family_continues(&head(2, b"x"), &head(3, b"y")));
        assert!(!family_continues(&head(2, b"x"), &head(2, b"y")) && !family_continues(&head(2, b"x"), &head(1, b"x")));
    }
}
