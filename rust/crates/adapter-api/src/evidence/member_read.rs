//! Pool authority for one delegated member read.

#[path = "member_read_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod member_read_step;

use rtdb_value::error::public;
use rtdb_crypto::cbor::Reader;
use prost::Message;
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::CellName, tenant::ActorKey};
use sha2::{Digest, Sha256};

use crate::data::v1::{DescendantBindingProbeRequest, MemberReadDelegation};

#[derive(PartialEq, Eq)]
struct Statement {
    cell: String,
    pool: String,
    activation: u64,
    digest: [u8; 32],
}

impl Signable for Statement {
    const DOMAIN: SigningDomain = SigningDomain::MemberRead;
    const MAX_PAYLOAD_BYTES: usize = 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let (cell, pool, activation, digest) = member_read_step::wire_fields(
            (&self.cell, &self.pool), (self.activation, &self.digest),
        );
        super::cbor(|b| b.array(member_read_step::statement_items()).str(cell).str(pool).u64(activation).bytes(digest))
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if !member_read_step::statement_header(decoder.array()?) {
            return None;
        }
        let statement = Self {
            cell: decoder.str()?.into(),
            pool: decoder.str()?.into(),
            activation: decoder.u64()?,
            digest: member_read_step::read_digest(decoder.bytes()?)?,
        };
        member_read_step::complete(statement, decoder.finished())
    }
}

fn digest(delegation: &MemberReadDelegation) -> [u8; 32] {
    let mut unsigned = delegation.clone();
    unsigned.signature.clear();
    Sha256::digest(unsigned.encode_to_vec()).into()
}

pub fn message_digest(request: &impl Message) -> [u8; 32] {
    Sha256::digest(request.encode_to_vec()).into()
}

pub fn descendant_probe_digest(request: &DescendantBindingProbeRequest) -> [u8; 32] {
    let mut unsigned = request.clone();
    unsigned.delegation = None;
    Sha256::new_with_prefix(b"rtdb.data.v1/descendant-binding-probe/v2\0")
        .chain_update(unsigned.encode_to_vec()).finalize().into()
}

pub fn seal(
    delegation: &mut MemberReadDelegation,
    cell: &str,
    pool: &str,
    signer: &PoolSigner,
) -> Result<()> {
    let realm = CellName::try_from(cell.to_owned()).map_err(|_| invalid())?;
    account(delegation, &realm)?;
    let (cell, pool, activation) = member_read_step::signing_scope(cell, pool, signer.version());
    let statement = Statement { cell: cell.into(), pool: pool.into(), activation, digest: digest(delegation) };
    delegation.signature = Signed::sign(&statement, signer)?.into_bytes().into();
    Ok(())
}

/// The account that the issuer read for. None is the holder of the grant chain itself.
fn account(delegation: &MemberReadDelegation, realm: &CellName) -> Result<Option<ActorKey>> {
    delegation.account.as_ref().map(|account| {
        if account.cell != realm.as_str() { return Err(invalid()); }
        Ok(ActorKey { cell: realm.clone(), digest: account.key_digest[..].try_into().map_err(|_| invalid())? })
    }).transpose()
}

fn invalid() -> Anomaly {
    Anomaly::from_code(
        public::PROTECTED_ROW_UNREADABLE.code(),
        "The member read delegation is invalid",
    )
}

/// A delegation authenticated for one request and member. Expiry uses the member's skew ceiling.
pub struct VerifiedDelegation {
    not_after: i64,
    account: Option<ActorKey>,
}

impl VerifiedDelegation {
    /// The opaque key of the account that the issuer authenticated. None names the holder of the delegation's own chain, and
    /// the receiver takes that key from the chain it verified.
    pub fn account(&self) -> Option<&ActorKey> { self.account.as_ref() }

    pub fn require_live(&self, now: i64, skew_ceil_micros: i64) -> Result<()> {
        if !super::pool_step::live(now, self.not_after, skew_ceil_micros) {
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
    if !super::pool_step::in_scope(statement.cell == cell, statement.pool == pool, statement.activation, slot.version())
        || !super::pool_step::delegated(
            statement.digest == digest(delegation),
            delegation.member.as_ref() == member.as_slice(),
            delegation.request_digest.as_ref() == request_digest.as_slice(),
        )
    {
        return Err(invalid());
    }
    let realm = CellName::try_from(cell.to_owned()).map_err(|_| invalid())?;
    Ok(VerifiedDelegation { not_after: delegation.not_after, account: account(delegation, &realm)? })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skewed_expiry_saturates_at_both_ends() {
        for (expiry, skew) in [(i64::MAX, 1), (i64::MIN, -1), (-1, 1), (100, -5)] {
            for now in [i64::MIN, i64::MIN + 1, 0, 95, 96, i64::MAX] {
                assert_eq!(super::super::pool_step::live(now, expiry, skew), now <= expiry.saturating_add(skew));
            }
        }
    }

    #[test]
    fn delegation_binds_request_member_pool_and_expiry_with_skew() {
        let signer = PoolSigner::new(1, &[23; 32]);
        let request = DescendantBindingProbeRequest { parent_request_digest: vec![1; 32].into(), ..Default::default() };
        let member = [7; 16];
        let named = |cell: &str, byte| ActorKey { cell: CellName::try_from(cell.to_owned()).unwrap(), digest: [byte; 32] };
        let mut delegation = MemberReadDelegation {
            account: Some((&named("cell", 4)).into()),
            database_token: vec![2; 32].into(),
            request_digest: descendant_probe_digest(&request).to_vec().into(),
            member: member.to_vec().into(),
            not_after: 100,
            signature: Default::default(),
        };
        seal(&mut delegation, "cell", "pool", &signer).unwrap();
        let slot = signer.slot();
        let verified = verify(&delegation, descendant_probe_digest(&request), member, "cell", "pool", &slot).unwrap();
        assert_eq!(verified.account(), Some(&named("cell", 4)));
        assert!(verified.require_live(105, 5).is_ok());
        assert!(verified.require_live(106, 5).is_err());
        assert!(verify(&delegation, descendant_probe_digest(&request), member, "cell", "other", &slot).is_err());
        assert!(verify(&delegation, descendant_probe_digest(&request), [8; 16], "cell", "pool", &slot).is_err());
        assert!(
            verify(
                &delegation,
                descendant_probe_digest(&DescendantBindingProbeRequest::default()),
                member,
                "cell",
                "pool",
                &slot
            )
            .is_err()
        );
        let mut changed_chain = delegation.clone();
        changed_chain.database_token = vec![3; 32].into();
        assert!(verify(&changed_chain, descendant_probe_digest(&request), member, "cell", "pool", &slot).is_err());
        for substituted in [Some((&named("cell", 5)).into()), None] {
            let changed = MemberReadDelegation { account: substituted, ..delegation.clone() };
            assert!(verify(&changed, descendant_probe_digest(&request), member, "cell", "pool", &slot).is_err());
        }

        let mut holder = MemberReadDelegation { account: None, ..delegation.clone() };
        seal(&mut holder, "cell", "pool", &signer).unwrap();
        assert_eq!(verify(&holder, descendant_probe_digest(&request), member, "cell", "pool", &slot).unwrap().account(), None);

        delegation.account = Some((&named("other", 4)).into());
        assert!(seal(&mut delegation, "cell", "pool", &signer).is_err());
        let statement = Statement { cell: "cell".into(), pool: "pool".into(), activation: signer.version(), digest: digest(&delegation) };
        delegation.signature = Signed::sign(&statement, &signer).unwrap().into_bytes().into();
        assert!(verify(&delegation, descendant_probe_digest(&request), member, "cell", "pool", &slot).is_err());
    }
}

impl From<&ActorKey> for crate::data::v1::MemberAccount {
    fn from(actor: &ActorKey) -> Self {
        Self { cell: actor.cell.to_string(), key_digest: actor.digest.to_vec().into() }
    }
}
