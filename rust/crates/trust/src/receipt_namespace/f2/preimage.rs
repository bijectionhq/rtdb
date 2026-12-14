#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DOMAIN: &[u8; 21] = b"rtdb.authz/receiptF2\0";

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn big_endian(word: u64) -> Seq<u8> {
        seq![
            (word >> 56u64) as u8, (word >> 48u64) as u8, (word >> 40u64) as u8,
            (word >> 32u64) as u8, (word >> 24u64) as u8, (word >> 16u64) as u8,
            (word >> 8u64) as u8, word as u8,
        ]
    }

    pub open spec fn preimage(
        epoch: u64, realm: Seq<u8>, source: Seq<u8>, actor: Seq<u8>, database: Seq<u8>, raw: Seq<u8>, birth: Seq<u8>,
    ) -> Seq<u8> {
        DOMAIN@ + big_endian(epoch) + realm + source + actor + database + raw + birth
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == big_endian(epoch)))]
fn encode_epoch(epoch: u64) -> [u8; 8] {
    let bytes = [
        (epoch >> 56u64) as u8, (epoch >> 48u64) as u8, (epoch >> 40u64) as u8, (epoch >> 32u64) as u8,
        (epoch >> 24u64) as u8, (epoch >> 16u64) as u8, (epoch >> 8u64) as u8, epoch as u8,
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= big_endian(epoch)); };
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == preimage(epoch, realm@, source@, actor@, database@, raw@, birth@),
))]
pub(super) fn encode(
    epoch: u64, realm: &[u8; 32], source: &[u8; 32], actor: &[u8; 32], database: &[u8; 16], raw: &[u8; 32], birth: &[u8],
) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(DOMAIN);
    bytes.extend_from_slice(&encode_epoch(epoch));
    bytes.extend_from_slice(realm);
    bytes.extend_from_slice(source);
    bytes.extend_from_slice(actor);
    bytes.extend_from_slice(database);
    bytes.extend_from_slice(raw);
    bytes.extend_from_slice(birth);
    bytes
}
