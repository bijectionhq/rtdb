//! One non-delegable bearer. Only the cell's provisioned issuer authenticates a role.
use std::collections::BTreeSet;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rtdb_crypto::{KeyDigest, Signer, cbor::{Reader, Writer}, signed::{Signable, Signed, SigningDomain}};
use rtdb_domain::names::{CellName, PoolName};
use rtdb_trust::{
    access::Access, acl::{Coverage, LabelCoverage, PoolCeiling, NonemptyPools, MAX_COVERAGE_RANGES, MAX_TOKEN_BYTES, DatabaseRole},
    policy::PoolPolicy, rights::{Right, RightSet},
};
use rtdb_value::{error::{Anomaly, Result}, key_range::KeyRange, timestamp::Timestamp};

pub const MAX_TOKEN_MICROS: i64 = 300_000_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatabaseClaims {
    pub cell: CellName,
    pub issued_at: Timestamp,
    pub subject_key: KeyDigest,
    pub pool_ceiling: PoolCeiling,
    pub coverage: Coverage,
    pub rights: RightSet,
    pub expires_at: Timestamp,
    /// Optional lifecycle permissions issued by the cell.
    pub access: Option<Access>,
}

impl Signable for DatabaseClaims {
    const DOMAIN: SigningDomain = SigningDomain::DatabaseBearer;
    const MAX_PAYLOAD_BYTES: usize = MAX_TOKEN_BYTES;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Writer::new();
        encoder.array(8).str(self.cell.as_str()).i64(self.issued_at.0).bytes(&self.subject_key);
        encode_pool_ceiling(&mut encoder, &self.pool_ceiling);
        encode_coverage(&mut encoder, &self.coverage);
        encoder.u16(self.rights.bits()).i64(self.expires_at.0).u16(self.access.map_or(0, |access| access.bits()));
        encoder.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if decoder.array()? != 8 { return None; }
        let cell = CellName::try_from(decoder.str()?.to_owned()).ok()?;
        let issued_at = Timestamp(decoder.i64()?);
        let subject_key = decoder.bytes()?.try_into().ok()?;
        let pool_ceiling = decode_pool_ceiling(&mut decoder)?;
        let coverage = decode_coverage(&mut decoder)?;
        let rights = RightSet::from_bits(decoder.u16()?)?;
        let expires_at = Timestamp(decoder.i64()?);
        let access = match decoder.u16()? { 0 => None, bits => Some(Access::from_bits(bits)?) };
        if !decoder.finished() || rights.is_empty() || !coverage.valid() || expires_at.0 <= 0 { return None; }
        Some(Self { cell, issued_at, subject_key, pool_ceiling, coverage, rights, expires_at, access })
    }
}

#[derive(Clone)]
pub struct DatabaseToken {
    signed: Signed<DatabaseClaims>,
    claims: DatabaseClaims,
}

impl DatabaseToken {
    pub fn sign(claims: &DatabaseClaims, issuer: &dyn Signer) -> Result<Self> {
        Self::decode_cbor(Signed::sign(claims, issuer)?.as_bytes())
    }

    pub fn decode_cbor(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() || bytes.len() > MAX_TOKEN_BYTES { return Err(invalid()); }
        Self::from_signed(Signed::<DatabaseClaims>::from_bytes(bytes)?)
    }

    pub fn from_signed(signed: Signed<DatabaseClaims>) -> Result<Self> {
        if signed.as_bytes().len() > MAX_TOKEN_BYTES { return Err(invalid()); }
        let claims = signed.unverified_payload()?;
        Ok(Self { signed, claims })
    }

    pub fn decode_base64url(text: &[u8]) -> Result<Self> {
        if text.len() > MAX_TOKEN_BYTES * 4 / 3 + 2 { return Err(invalid()); }
        Self::decode_cbor(&URL_SAFE_NO_PAD.decode(text).map_err(|_| invalid())?)
    }

    pub fn cell(&self) -> &CellName { &self.claims.cell }
    pub fn subject(&self) -> KeyDigest { self.claims.subject_key }
    pub fn encode_cbor(&self) -> Vec<u8> { self.signed.as_bytes().to_vec() }
    pub fn encode_base64url(&self) -> String { URL_SAFE_NO_PAD.encode(self.signed.as_bytes()) }

    pub fn verify(&self, policy: &PoolPolicy, subject: KeyDigest, now: Timestamp) -> Result<DatabaseRole> {
        let issuer = policy.roots().issuer().ok_or_else(invalid)?;
        if policy.pool_signer().is_some_and(|slot| slot.key() == issuer) { return Err(invalid()); }
        let claims = self.signed.verify(issuer)?;
        let lifetime = claims.expires_at.0.checked_sub(claims.issued_at.0).ok_or_else(invalid)?;
        if claims.cell != *policy.cell() || subject == [0; 32] || claims.subject_key != subject
            || !claims.pool_ceiling.admits(policy.pool()) || claims.rights.contains(Right::RetirePool)
            || now < claims.issued_at || now >= claims.expires_at || lifetime > MAX_TOKEN_MICROS {
            return Err(invalid());
        }
        Ok(DatabaseRole {
            cell: claims.cell, subject_key: subject, pool_ceiling: claims.pool_ceiling, coverage: claims.coverage,
            rights: claims.rights, expires_at: claims.expires_at, access: claims.access,
        })
    }
}

fn encode_coverage(
    encoder: &mut Writer,
    coverage: &Coverage,
) {
    match coverage {
        Coverage::Cell => {
            encoder.array(1).u8(0);
        }
        Coverage::KeyRanges { ranges } => {
            encoder.array(2).u8(1).array(ranges.len() as u64);
            for range in ranges {
                match range.end() {
                    Some(end) => {
                        encoder.array(2).bytes(range.start()).bytes(end);
                    }
                    None => {
                        encoder.array(1).bytes(range.start());
                    }
                }
            }
        }
        Coverage::Database { id, birth_key, labels } => {
            encoder.array(4).u8(2).bytes(id).bytes(birth_key);
            encode_label_coverage(encoder, labels);
        }
    }
}

fn encode_label_coverage(
    encoder: &mut Writer,
    labels: &LabelCoverage,
) {
    match labels {
        LabelCoverage::All => {
            encoder.array(1).u8(0);
        }
        LabelCoverage::Only(scope) => {
            encoder.array(3).u8(1);
            encoder.array(scope.read.len() as u64);
            for label in &scope.read {
                encoder.bytes(label);
            }
            encoder.array(scope.write.len() as u64);
            for label in &scope.write {
                encoder.bytes(label);
            }
        }
    }
}

fn decode_labels(input: &mut Reader<'_>) -> Option<BTreeSet<Vec<u8>>> {
    let mut labels = BTreeSet::new();
    for _ in 0..input.array()? {
        let label = input.bytes()?;
        if labels.last().is_some_and(|prior: &Vec<u8>| prior.as_slice() >= label) { return None; }
        labels.insert(label.to_vec());
    }
    Some(labels)
}

fn decode_coverage(input: &mut Reader<'_>) -> Option<Coverage> {
    match (input.array()?, input.u8()?) {
        (1, 0) => Some(Coverage::Cell),
        (2, 1) => {
            let count = usize::try_from(input.array()?).ok()?;
            if !(1..=MAX_COVERAGE_RANGES).contains(&count) { return None; }
            let mut ranges = Vec::with_capacity(count);
            for _ in 0..count {
                let fields = input.array()?;
                let start = input.bytes()?.to_vec();
                let end = match fields { 1 => None, 2 => Some(input.bytes()?.to_vec()), _ => return None };
                ranges.push(KeyRange::new(start, end).ok()?);
            }
            Some(Coverage::KeyRanges { ranges })
        }
        (4, 2) => Some(Coverage::Database {
            id: input.bytes()?.try_into().ok()?,
            birth_key: input.bytes()?.to_vec(),
            labels: match (input.array()?, input.u8()?) {
                (1, 0) => LabelCoverage::All,
                (3, 1) => LabelCoverage::Only(rtdb_domain::scope::ScopeGrant {
                    read: decode_labels(input)?, write: decode_labels(input)?,
                }),
                _ => return None,
            },
        }),
        _ => None,
    }
}

fn encode_pool_ceiling(
    encoder: &mut Writer, ceiling: &PoolCeiling,
) {
    match ceiling {
        PoolCeiling::CellWide => { encoder.array(1).u8(0); }
        PoolCeiling::Pools { pools } => {
            encoder.array(2).u8(1).array(pools.names().len() as u64);
            for pool in pools.names() {
                encoder.str(pool.as_str());
            }
        }
    }
}

fn decode_pool_ceiling(input: &mut Reader<'_>) -> Option<PoolCeiling> {
    match (input.array()?, input.u8()?) {
        (1, 0) => Some(PoolCeiling::CellWide),
        (2, 1) => {
            let mut pools = Vec::new();
            for _ in 0..input.array()? {
                let pool = PoolName::try_from(input.str()?.to_owned()).ok()?;
                if pools.last().is_some_and(|prior| prior >= &pool) { return None; }
                pools.push(pool);
            }
            Some(PoolCeiling::Pools { pools: NonemptyPools::try_from(pools).ok()? })
        }
        _ => None,
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(rtdb_trust::errors::WORKLOAD_GRANT, "Invalid database bearer")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_trust::{access::AssignmentRoot, policy::CellPolicySnapshot};
    use rtdb_crypto::evidence::PoolSigner;

    #[test]
    fn only_the_cell_issuer_can_bind_a_database_role_to_a_subject_and_pool() {
        let issuer = PoolSigner::new(1, &[1; 32]);
        let evidence = PoolSigner::new(1, &[2; 32]);
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let policy = CellPolicySnapshot::genesis().with_issuer(&AssignmentRoot::new(issuer.slot().key().clone())).unwrap();
        let here = PoolPolicy::new(cell.clone(), pool.clone(), policy.clone(), Some(evidence.slot()));
        let reused = PoolPolicy::new(cell.clone(), pool.clone(), policy.clone(), Some(issuer.slot()));
        let claims = DatabaseClaims {
            cell: cell.clone(), issued_at: Timestamp(10), expires_at: Timestamp(20), subject_key: [3; 32],
            pool_ceiling: PoolCeiling::only(pool.clone()), rights: RightSet::only(Right::Read), access: None,
            coverage: Coverage::Database { id: [4; 16], birth_key: vec![1], labels: LabelCoverage::All },
        };
        let issued = DatabaseToken::sign(&claims, &issuer).unwrap();
        let token = DatabaseToken::decode_base64url(issued.encode_base64url().as_bytes()).unwrap();
        let verify = |token: &DatabaseToken, at, policy: &PoolPolicy| token.verify(policy, claims.subject_key, Timestamp(at));
        assert_eq!(verify(&token, 10, &here).unwrap().rights, claims.rights);
        assert!(verify(&DatabaseToken::sign(&claims, &evidence).unwrap(), 10, &here).is_err());
        assert!(token.verify(&here, [5; 32], Timestamp(10)).is_err());
        assert!(verify(&token, 10, &reused).is_err());
        assert!(verify(&token, 9, &here).is_err());
        assert!(verify(&token, 20, &here).is_err());
        let elsewhere = PoolPolicy::new(cell, PoolName::try_from("other".to_owned()).unwrap(), policy.clone(), None);
        assert!(verify(&token, 10, &elsewhere).is_err());
        let foreign = PoolPolicy::new(CellName::try_from("other".to_owned()).unwrap(), pool, policy, None);
        assert!(verify(&token, 10, &foreign).is_err());
        let scoped = DatabaseClaims {
            coverage: Coverage::Database {
                id: [4; 16], birth_key: vec![1],
                labels: LabelCoverage::Only(rtdb_domain::scope::ScopeGrant { read: [b"private".to_vec()].into(), ..Default::default() }),
            },
            ..claims.clone()
        };
        let narrow = verify(&DatabaseToken::sign(&scoped, &issuer).unwrap(), 10, &here).unwrap();
        assert_eq!(narrow.coverage, scoped.coverage);
        assert!(!narrow.coverage.admits(rtdb_trust::acl::AccessTarget::Database {
            id: [4; 16], birth_key: &[1], labels: &LabelCoverage::All,
        }));
        let long = DatabaseClaims { expires_at: Timestamp(11 + MAX_TOKEN_MICROS), ..claims.clone() };
        assert!(verify(&DatabaseToken::sign(&long, &issuer).unwrap(), 10, &here).is_err());
        assert!(DatabaseToken::decode_cbor(&[0; MAX_TOKEN_BYTES + 1]).is_err());
    }
}
