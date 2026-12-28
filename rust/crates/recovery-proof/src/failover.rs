//! What one order to fail a region over came to, under the signature of the Control that carried it out.

use rtdb_crypto::{PublicKey, Signer, cbor::{Reader, Writer}, signed::{Signable, Signed, SigningDomain}};
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

use crate::{
    cell::{BirthBinding, DeclaredLossBirth, ReaderGrant, RegionLoss, WriterFence},
    cose::{array, fixed, list, nonzero, uuid},
    fault,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod failover_w40_step;
use failover_w40_step::{End, Layout, fields};

/// Control certifies the exact restorable set for one fresh operator observation.
pub struct CutObservation([u8; 32]);

impl CutObservation {
    pub fn latest(coverage: &crate::verified::VerifiedCoverage<'_>, replacement: &str, challenge: &[u8; 16]) -> Self {
        let cut = coverage.cut();
        let points = cut.living().filter_map(|(entry, _)| {
            failover_w40_step::observed_point(*entry.bucket.database.as_bytes(), entry.covered_version, entry.open_erase)
        });
        Self::new(&cut.manifest().cell, replacement, challenge, &cut.digest(), points)
    }

    pub fn new(
        source: &str, replacement: &str, challenge: &[u8; 16], manifest: &[u8; 32],
        points: impl Iterator<Item = ([u8; 16], u64)>,
    ) -> Self {
        use sha2::{Digest, Sha256};
        let mut header = Writer::new();
        header.array(fields(Layout::ObservationHeader)).str(source).str(replacement).bytes(challenge).bytes(manifest);
        let mut hash = Sha256::new_with_prefix(header.finish());
        for (database, version) in points {
            hash.update(database);
            hash.update(version.to_be_bytes());
        }
        Self(hash.finalize().into())
    }

    pub fn verify(&self, signature: &[u8], key: &PublicKey) -> Result<()> {
        Signed::attach(self, signature)?.verify(key).map(drop)
    }
}

impl Signable for CutObservation {
    const DOMAIN: SigningDomain = SigningDomain::RegionCut;
    const MAX_PAYLOAD_BYTES: usize = 34;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.bytes(&self.0);
        out.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes);
        let digest = fixed(&mut input)?;
        input.finished().then_some(Self(digest))
    }
}

/// The most databases that one order names.
pub const MAX_FAILOVER_DATABASES: usize = 64;

/// The lost Cell can write no more, and each named database came to one of two ends. Nothing here is still under way.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Failover {
    /// The settled fence, and until when the images of the lost Cell can be read.
    pub grant: ReaderGrant,
    /// In the order in which they were named.
    pub databases: Vec<FailedOver>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FailedOver {
    pub source: Uuid,
    pub replacement: Uuid,
    pub end: FailoverEnd,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FailoverEnd {
    /// The replacement serves the history of the source up to the certified cut.
    Serves(TakenOver),
    /// The id of the replacement was spent before its birth. The source is free to be taken over under another id.
    IdSpent,
}

/// The parts of a [`DeclaredLossBirth`] that the certificate does not state elsewhere.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TakenOver {
    pub covered_position: u64,
    pub covered_version: u64,
    pub database_certificate_digest: [u8; 32],
    pub replacement_birth_digest: [u8; 32],
    /// That of the birth, by the Control that recorded it. It can be an earlier one than the Control of the certificate.
    pub signature: Vec<u8>,
}

impl FailedOver {
    pub fn serves(birth: DeclaredLossBirth) -> Self {
        let DeclaredLossBirth { binding, signature } = birth;
        Self {
            source: binding.source_database, replacement: binding.replacement_database,
            end: FailoverEnd::Serves(TakenOver {
                covered_position: binding.covered_position, covered_version: binding.covered_version,
                database_certificate_digest: binding.database_certificate_digest,
                replacement_birth_digest: binding.replacement_birth_digest, signature,
            }),
        }
    }

    /// The signed birth of the replacement under `fence`, where it has one.
    pub fn birth(&self, fence: &WriterFence) -> Option<DeclaredLossBirth> {
        let FailoverEnd::Serves(taken) = &self.end else { return None };
        Some(DeclaredLossBirth {
            binding: BirthBinding {
                fence: fence.clone(), source_database: self.source, replacement_database: self.replacement,
                covered_position: taken.covered_position, covered_version: taken.covered_version,
                database_certificate_digest: taken.database_certificate_digest,
                replacement_birth_digest: taken.replacement_birth_digest,
            },
            signature: taken.signature.clone(),
        })
    }
}

impl Failover {
    pub fn sign(self, signer: &dyn Signer) -> Result<SignedFailover> {
        let signature = Signed::sign(&self, signer)?.into_detached()?;
        Ok(SignedFailover { failover: self, signature, control_spki: signer.spki() })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignedFailover {
    pub failover: Failover,
    /// Canonical detached COSE_Sign1 over [`Failover`].
    pub signature: Vec<u8>,
    /// Names the signer. It proves nothing by itself.
    pub control_spki: Vec<u8>,
}

impl SignedFailover {
    /// `key` is that of the replacement Cell's Control, learned from somewhere else.
    pub fn verify(&self, key: &PublicKey) -> Result<()> {
        Signed::<Failover>::attach(&self.failover, &self.signature)
            .and_then(|signed| signed.verify(key))
            .map(drop)
            .map_err(|_| fault("The signature of a failover certificate does not check"))
    }
}

impl Signable for Failover {
    const DOMAIN: SigningDomain = SigningDomain::RegionFailover;
    const MAX_PAYLOAD_BYTES: usize = 64 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut out = Writer::new();
        let ReaderGrant { fence: WriterFence { loss, generation }, expires_at } = &self.grant;
        out.array(fields(Layout::Certificate))
            .bytes(loss.operation.as_bytes())
            .str(&loss.source_cell)
            .str(&loss.replacement_cell)
            .str(&loss.partner_region)
            .bytes(&loss.manifest_digest)
            .u64(loss.expected_writer_generation.get())
            .u64(generation.get())
            .i64(expires_at.0)
            .array(self.databases.len() as u64);
        for FailedOver { source, replacement, end } in &self.databases {
            out.array(fields(Layout::Database)).bytes(source.as_bytes()).bytes(replacement.as_bytes());
            match end {
                FailoverEnd::Serves(taken) => out.array(fields(Layout::TakenOver))
                    .u64(taken.covered_position)
                    .u64(taken.covered_version)
                    .bytes(&taken.database_certificate_digest)
                    .bytes(&taken.replacement_birth_digest)
                    .bytes(&taken.signature),
                FailoverEnd::IdSpent => out.null(),
            };
        }
        out.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes);
        array(&mut input, fields(Layout::Certificate))?;
        let failover = Self {
            grant: ReaderGrant {
                fence: WriterFence {
                    loss: RegionLoss {
                        operation: uuid(&mut input)?,
                        source_cell: input.str()?.to_owned(),
                        replacement_cell: input.str()?.to_owned(),
                        partner_region: input.str()?.to_owned(),
                        manifest_digest: fixed(&mut input)?,
                        expected_writer_generation: nonzero(&mut input)?,
                    },
                    generation: nonzero(&mut input)?,
                },
                expires_at: Timestamp(input.i64()?),
            },
            databases: list(&mut input, decode_database)?,
        };
        input.finished().then_some(failover)
    }
}

fn decode_database(input: &mut Reader<'_>) -> Option<FailedOver> {
    array(input, fields(Layout::Database))?;
    let (source, replacement) = (uuid(input)?, uuid(input)?);
    Some(FailedOver { source, replacement, end: decode_end(input)? })
}

fn decode_end(input: &mut Reader<'_>) -> Option<FailoverEnd> {
    let absent = input.absent()?;
    let found = if absent { None } else { input.array() };
    Some(match failover_w40_step::end_read(absent, found)? {
        End::IdSpent => FailoverEnd::IdSpent,
        End::Serves => FailoverEnd::Serves(TakenOver {
            covered_position: input.u64()?,
            covered_version: input.u64()?,
            database_certificate_digest: fixed(input)?,
            replacement_birth_digest: fixed(input)?,
            signature: input.bytes()?.to_vec(),
        }),
    })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::*;

    fn failover() -> Failover {
        let fence = WriterFence {
            loss: RegionLoss {
                operation: Uuid::from_u128(1), source_cell: "source".into(), replacement_cell: "partner".into(),
                partner_region: "west".into(), manifest_digest: [17; 32], expected_writer_generation: NonZeroU64::MIN,
            },
            generation: NonZeroU64::new(2).unwrap(),
        };
        let birth = DeclaredLossBirth {
            binding: BirthBinding {
                fence: fence.clone(), source_database: Uuid::from_u128(3), covered_position: 7, covered_version: 5,
                database_certificate_digest: [1; 32], replacement_database: Uuid::from_u128(4), replacement_birth_digest: [2; 32],
            },
            signature: vec![9; 80],
        };
        let served = FailedOver::serves(birth.clone());
        assert_eq!(served.birth(&fence), Some(birth));
        let spent = FailedOver { source: Uuid::from_u128(5), replacement: Uuid::from_u128(6), end: FailoverEnd::IdSpent };
        assert_eq!(spent.birth(&fence), None);
        Failover { grant: ReaderGrant { fence, expires_at: Timestamp(900) }, databases: vec![served, spent] }
    }

    #[test]
    fn a_certificate_reads_back_as_it_was_written() {
        let whole = failover().encode_cbor();
        assert_eq!(Failover::decode_cbor(&whole), Some(failover()));
        assert_eq!(Failover::decode_cbor(&whole[..whole.len() - 1]), None);
        assert_eq!(Failover::decode_cbor(&[&whole[..], &[0]].concat()), None);
    }

    #[test]
    fn the_largest_order_fits_into_one_certificate() {
        let mut largest = failover();
        largest.grant.fence.loss.source_cell = "c".repeat(255);
        largest.grant.fence.loss.replacement_cell = "r".repeat(255);
        largest.databases = vec![largest.databases[0].clone(); MAX_FAILOVER_DATABASES];
        assert!(largest.encode_cbor().len() <= Failover::MAX_PAYLOAD_BYTES);
    }
}
