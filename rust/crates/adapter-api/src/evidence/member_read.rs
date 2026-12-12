//! Pool authority for one delegated member read.

use minicbor::{Decoder, Encoder};
use prost::Message;
use rtdb_crypto::signed::{Signable, Signed};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::error::{Anomaly, ForbiddenKind, Kind, Result};
use sha2::{Digest, Sha256};

use crate::data::v1::{DescendantBindingProbeRequest, MemberReadDelegation, ReadRequest};

#[derive(PartialEq, Eq)]
struct Statement {
    cell: String,
    pool: String,
    activation: u64,
    digest: [u8; 32],
}

impl Signable for Statement {
    const DOMAIN: &'static str = "rtdb.data.v1/member-read/v1";
    const MAX_PAYLOAD_BYTES: usize = 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Encoder::new(Vec::new());
        encoder
            .array(4)
            .unwrap()
            .str(&self.cell)
            .unwrap()
            .str(&self.pool)
            .unwrap()
            .u64(self.activation)
            .unwrap()
            .bytes(&self.digest)
            .unwrap();
        encoder.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(4) {
            return None;
        }
        let statement = Self {
            cell: decoder.str().ok()?.into(),
            pool: decoder.str().ok()?.into(),
            activation: decoder.u64().ok()?,
            digest: decoder.bytes().ok()?.try_into().ok()?,
        };
        (decoder.position() == bytes.len()).then_some(statement)
    }
}

fn digest(delegation: &MemberReadDelegation) -> [u8; 32] {
    let mut unsigned = delegation.clone();
    unsigned.signature.clear();
    Sha256::digest(unsigned.encode_to_vec()).into()
}

pub fn request_digest(request: &ReadRequest) -> [u8; 32] {
    message_digest(request)
}

pub fn message_digest(request: &impl Message) -> [u8; 32] {
    Sha256::digest(request.encode_to_vec()).into()
}

pub fn descendant_probe_digest(request: &DescendantBindingProbeRequest) -> [u8; 32] {
    let mut unsigned = request.clone();
    unsigned.delegation = None;
    Sha256::new_with_prefix(b"rtdb.data.v1/descendant-binding-probe/v1\0")
        .chain_update(unsigned.encode_to_vec()).finalize().into()
}

pub fn seal(
    delegation: &mut MemberReadDelegation,
    cell: &str,
    pool: &str,
    signer: &PoolSigner,
) -> Result<()> {
    let statement = Statement {
        cell: cell.into(),
        pool: pool.into(),
        activation: signer.version(),
        digest: digest(delegation),
    };
    delegation.signature = Signed::sign(&statement, signer)?.into_bytes().into();
    Ok(())
}

fn invalid() -> Anomaly {
    Anomaly::from_code(
        Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable).code(),
        "The member read delegation is invalid",
    )
}

/// A delegation authenticated for one request and member. Expiry uses the member's skew ceiling.
pub struct VerifiedDelegation {
    not_after: i64,
}

impl VerifiedDelegation {
    pub fn require_live(&self, now: i64, skew_ceil_micros: i64) -> Result<()> {
        if now > self.not_after.saturating_add(skew_ceil_micros) {
            return Err(invalid());
        }
        Ok(())
    }
}

pub fn verify(
    delegation: &MemberReadDelegation,
    request_digest: [u8; 32],
    member: [u8; 16],
    cell: &str,
    pool: &str,
    slot: &PoolSignerSlot,
) -> Result<VerifiedDelegation> {
    let statement = Signed::<Statement>::from_bytes(&delegation.signature)
        .and_then(|signed| signed.verify(slot.key()))
        .map_err(|_| invalid())?;
    if statement.cell != cell
        || statement.pool != pool
        || statement.activation != slot.version()
        || statement.digest != digest(delegation)
        || delegation.member.as_ref() != member.as_slice()
        || delegation.request_digest.as_ref() != request_digest.as_slice()
    {
        return Err(invalid());
    }
    Ok(VerifiedDelegation {
        not_after: delegation.not_after,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delegation_binds_request_member_pool_and_expiry_with_skew() {
        let signer = PoolSigner::new(1, &[23; 32]);
        let request = ReadRequest {
            database: "root".into(),
            ..Default::default()
        };
        let member = [7; 16];
        let mut delegation = MemberReadDelegation {
            principal: vec![1; 32].into(),
            grant_chain: vec![2; 32].into(),
            request_digest: request_digest(&request).to_vec().into(),
            member: member.to_vec().into(),
            not_after: 100,
            signature: Default::default(),
        };
        seal(&mut delegation, "cell", "pool", &signer).unwrap();
        let slot = signer.slot();
        let verified = verify(&delegation, request_digest(&request), member, "cell", "pool", &slot).unwrap();
        assert!(verified.require_live(105, 5).is_ok());
        assert!(verified.require_live(106, 5).is_err());
        assert!(verify(&delegation, request_digest(&request), member, "cell", "other", &slot).is_err());
        assert!(verify(&delegation, request_digest(&request), [8; 16], "cell", "pool", &slot).is_err());
        assert!(
            verify(
                &delegation,
                request_digest(&ReadRequest::default()),
                member,
                "cell",
                "pool",
                &slot
            )
            .is_err()
        );
        delegation.grant_chain = vec![3; 32].into();
        assert!(verify(&delegation, request_digest(&request), member, "cell", "pool", &slot).is_err());
    }
}
