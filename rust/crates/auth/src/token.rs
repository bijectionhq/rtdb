//! One non-delegable bearer. Only the cell's provisioned issuer authenticates a role.
use std::borrow::Cow;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rtdb_crypto::{KeyDigest, Signer, cbor::{Reader, Writer}, signed::{Signable, Signed, SigningDomain}};
use rtdb_domain::names::{CellName, PoolName};
use rtdb_trust::{
    access::Access, acl::{Coverage, PoolCeiling, NonemptyPools, MAX_COVERAGE_RANGES, MAX_TOKEN_BYTES, DatabaseRole},
    policy::PoolPolicy, rights::{Right, RightSet},
};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::key_range::KeyRange};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod token_step;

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
        if !token_step::claims_header(decoder.array()?) { return None; }
        let cell = decode_cell(&mut decoder)?;
        let issued_at = Timestamp(decoder.i64()?);
        let subject_key = decode_fixed(&mut decoder)?;
        let pool_ceiling = decode_pool_ceiling(&mut decoder)?;
        let coverage = decode_coverage(&mut decoder)?;
        let rights = RightSet::from_bits(decoder.u16()?)?;
        let expires_at = Timestamp(decoder.i64()?);
        let bits = decoder.u16()?;
        let access = token_step::access_field(bits, Access::from_bits(bits))?;
        if !token_step::complete(decoder.finished(), rights.is_empty(), coverage.valid(), expires_at.0) { return None; }
        Some(Self { cell, issued_at, subject_key, pool_ceiling, coverage, rights, expires_at, access })
    }
}

#[derive(Clone)]
pub struct DatabaseToken {
    signed: Signed<DatabaseClaims>,
    // Keep only the routing fields across the policy lookup. Admission reads verified claims.
    cell: CellName,
    subject: KeyDigest,
}

impl DatabaseToken {
    pub fn sign(claims: &DatabaseClaims, issuer: &dyn Signer) -> Result<Self> {
        Self::from_signed(Signed::sign(claims, issuer)?)
    }

    pub fn decode_cbor(bytes: &[u8]) -> Result<Self> {
        Self::decode(Cow::Borrowed(bytes))
    }

    fn decode(bytes: Cow<'_, [u8]>) -> Result<Self> {
        if !token_step::envelope_size(bytes.len(), MAX_TOKEN_BYTES) { return Err(invalid()); }
        Self::from_signed(Signed::from_vec(bytes.into_owned())?)
    }

    pub fn from_signed(signed: Signed<DatabaseClaims>) -> Result<Self> {
        if !token_step::within_limit(signed.as_bytes().len(), MAX_TOKEN_BYTES) { return Err(invalid()); }
        let DatabaseClaims { cell, subject_key: subject, .. } = signed.unverified_payload()?;
        Ok(Self { signed, cell, subject })
    }

    pub fn decode_base64url(text: &[u8]) -> Result<Self> {
        if !token_step::within_limit(text.len(), MAX_TOKEN_BYTES * 4 / 3 + 2) { return Err(invalid()); }
        Self::decode(Cow::Owned(URL_SAFE_NO_PAD.decode(text).map_err(|_| invalid())?))
    }

    pub fn cell(&self) -> &CellName { &self.cell }
    pub fn subject(&self) -> KeyDigest { self.subject }
    pub(crate) fn as_cbor(&self) -> &[u8] { self.signed.as_bytes() }
    pub fn encode_cbor(&self) -> Vec<u8> { self.as_cbor().to_vec() }
    pub fn encode_base64url(&self) -> String { URL_SAFE_NO_PAD.encode(self.as_cbor()) }

    pub fn verify(&self, policy: &PoolPolicy, subject: KeyDigest, now: Timestamp) -> Result<DatabaseRole> {
        let issuer = policy.roots().issuer().ok_or_else(invalid)?;
        if !token_step::issuer_separate(policy.pool_signer().map(|slot| slot.key() == issuer)) { return Err(invalid()); }
        let claims = self.signed.verify(issuer)?;
        let current = token_step::live(claims.issued_at.0, now.0, claims.expires_at.0, MAX_TOKEN_MICROS);
        if !token_step::admits(
            claims.cell == *policy.cell(), subject == [0; 32], claims.subject_key == subject,
            claims.pool_ceiling.admits(policy.pool()), claims.rights.contains(Right::RetirePool), current,
        ) {
            return Err(invalid());
        }
        Ok(DatabaseRole {
            cell: claims.cell, subject_key: subject, pool_ceiling: claims.pool_ceiling, coverage: claims.coverage,
            rights: claims.rights, expires_at: claims.expires_at, access: claims.access,
        })
    }
}

fn decode_cell(input: &mut Reader<'_>) -> Option<CellName> {
    CellName::try_from(input.str()?.to_owned()).ok()
}

fn decode_fixed<const N: usize>(input: &mut Reader<'_>) -> Option<[u8; N]> {
    input.bytes()?.try_into().ok()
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
            for range in ranges { encode_range(encoder, range); }
        }
        Coverage::Database { id, birth_key } => {
            encoder.array(3).u8(2).bytes(id).bytes(birth_key);
        }
    }
}

/// A range without an end is a list of its start alone.
fn encode_range(encoder: &mut Writer, range: &KeyRange) {
    match range.end() {
        Some(end) => { encoder.array(2).bytes(range.start()).bytes(end); }
        None => { encoder.array(1).bytes(range.start()); }
    }
}

fn decode_coverage(input: &mut Reader<'_>) -> Option<Coverage> {
    use token_step::CoverageForm;
    match token_step::coverage_form(input.array()?, input.u8()?) {
        CoverageForm::Cell => Some(Coverage::Cell),
        CoverageForm::Ranges => decode_ranges(input),
        CoverageForm::Database => Some(Coverage::Database {
            id: decode_fixed(input)?,
            birth_key: input.bytes()?.to_vec(),
        }),
        CoverageForm::Invalid => None,
    }
}

fn decode_ranges(input: &mut Reader<'_>) -> Option<Coverage> {
    let count = input.array()?;
    if !token_step::range_count(count, MAX_COVERAGE_RANGES) { return None; }
    let count = usize::try_from(count).ok()?;
    let mut ranges = Vec::with_capacity(count);
    for _ in 0..count {
        ranges.push(decode_range(input)?);
    }
    Some(Coverage::KeyRanges { ranges })
}

fn decode_range(input: &mut Reader<'_>) -> Option<KeyRange> {
    let bounded = token_step::range_has_end(input.array()?)?;
    let start = input.bytes()?.to_vec();
    let end = if bounded { Some(input.bytes()?.to_vec()) } else { None };
    KeyRange::new(start, end).ok()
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
    if !token_step::lists_pools(input.array()?, input.u8()?)? {
        return Some(PoolCeiling::CellWide);
    }
    Some(PoolCeiling::Pools { pools: NonemptyPools::try_from(decode_pools(input)?).ok()? })
}

/// The names of a pool list, each after the one before it.
fn decode_pools(input: &mut Reader<'_>) -> Option<Vec<PoolName>> {
    let mut pools = Vec::new();
    for _ in 0..input.array()? {
        let pool = PoolName::try_from(input.str()?.to_owned()).ok()?;
        if !token_step::pool_order(pools.last().map(|prior| prior < &pool)) { return None; }
        pools.push(pool);
    }
    Some(pools)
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
    fn an_unknown_access_bit_cannot_remove_the_restriction() {
        let field = |bits| token_step::access_field(bits, Access::from_bits(bits));
        assert_eq!(field(0), Some(None));
        assert_eq!(field(Access::READ.bits()), Some(Some(Access::READ)));
        assert_eq!(field(0x8000), None);
        assert_eq!(field(0x8000 | Access::READ.bits()), None);
    }

    #[test]
    fn coverage_and_pool_lists_require_canonical_forms() {
        let mut bytes = Writer::new();
        bytes.array(2).u8(1).array(2).array(2).bytes(b"a").bytes(b"b").array(1).bytes(b"c");
        let bytes = bytes.finish();
        let coverage = decode_coverage(&mut Reader::new(&bytes)).unwrap();
        let mut encoded = Writer::new();
        encode_coverage(&mut encoded, &coverage);
        assert_eq!(encoded.finish(), bytes);
        assert!(decode_coverage(&mut Reader::new(&[0x82, 1, 0x80])).is_none());
        assert!(decode_coverage(&mut Reader::new(&[0x81, 2])).is_none());

        for second in ["pool", "other"] {
            let mut list = Writer::new();
            list.array(2).u8(1).array(2).str("pool").str(second);
            assert!(decode_pool_ceiling(&mut Reader::new(&list.finish())).is_none());
        }
    }

    #[test]
    fn decoded_bearers_retain_the_original_envelope_and_only_route_before_verification() {
        let issuer = PoolSigner::new(1, &[1; 32]);
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let policy = CellPolicySnapshot::genesis().with_issuer(&AssignmentRoot::new(issuer.slot().key().clone())).unwrap();
        let here = PoolPolicy::new(cell.clone(), pool.clone(), policy, None);
        let claims = DatabaseClaims {
            cell: cell.clone(), issued_at: Timestamp(10), expires_at: Timestamp(20), subject_key: [3; 32],
            pool_ceiling: PoolCeiling::only(pool), rights: RightSet::only(Right::Read), access: Some(Access::READ),
            coverage: Coverage::Database {
                id: [4; 16], birth_key: vec![1; rtdb_storage_encoding::key_range::MAX_KEY_RANGE_BYTES],
            },
        };
        let issued = DatabaseToken::sign(&claims, &issuer).unwrap();
        let bytes = issued.encode_cbor();
        let start = bytes.as_ptr();
        let token = DatabaseToken::decode(Cow::Owned(bytes)).unwrap();
        assert_eq!(token.as_cbor().as_ptr(), start);
        assert_eq!(token.cell(), &cell);
        assert_eq!(token.subject(), claims.subject_key);
        let encoded = issued.encode_base64url();
        for token in [
            token,
            DatabaseToken::decode_cbor(issued.as_cbor()).unwrap(),
            DatabaseToken::decode_base64url(encoded.as_bytes()).unwrap(),
        ] {
            assert_eq!(token.as_cbor(), issued.as_cbor());
            let role = token.verify(&here, token.subject(), Timestamp(10)).unwrap();
            assert_eq!(role.coverage, claims.coverage);
            assert_eq!(role.access, claims.access);
        }
        let mut bad = issued.encode_cbor();
        *bad.last_mut().unwrap() ^= 1;
        let tampered = DatabaseToken::decode_base64url(URL_SAFE_NO_PAD.encode(bad).as_bytes()).unwrap();
        assert!(tampered.verify(&here, tampered.subject(), Timestamp(10)).is_err());
        for bytes in [vec![], vec![0; MAX_TOKEN_BYTES + 1]] {
            assert!(DatabaseToken::decode_cbor(&bytes).is_err());
            assert!(DatabaseToken::decode_base64url(URL_SAFE_NO_PAD.encode(bytes).as_bytes()).is_err());
        }
    }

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
            coverage: Coverage::Database { id: [4; 16], birth_key: vec![1] },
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
        let full = DatabaseClaims { expires_at: Timestamp(10 + MAX_TOKEN_MICROS), ..claims.clone() };
        assert!(verify(&DatabaseToken::sign(&full, &issuer).unwrap(), 10, &here).is_ok());
        let extreme = DatabaseClaims { issued_at: Timestamp(i64::MIN), expires_at: Timestamp(i64::MAX), ..claims.clone() };
        assert!(verify(&DatabaseToken::sign(&extreme, &issuer).unwrap(), 10, &here).is_err());
        let retirement = DatabaseClaims { rights: RightSet::only(Right::RetirePool), ..claims.clone() };
        assert!(verify(&DatabaseToken::sign(&retirement, &issuer).unwrap(), 10, &here).is_err());
        let long = DatabaseClaims { expires_at: Timestamp(11 + MAX_TOKEN_MICROS), ..claims.clone() };
        assert!(verify(&DatabaseToken::sign(&long, &issuer).unwrap(), 10, &here).is_err());
        assert!(DatabaseToken::decode_cbor(&[0; MAX_TOKEN_BYTES + 1]).is_err());
    }
}
