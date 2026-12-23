//! Evidence of a keyed enrollment at one deadline root.

use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
use rtdb_value::{coord::{TimedCut, Version}, error::{Anomaly, Result}, hash::Digest};
use uuid::Uuid;

use crate::changes::lanes::{LaneCount, Layout};

pub struct LayoutRead {
    pub cut: TimedCut,
    pub layout: Layout,
    pub witness: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct LayoutWitness {
    pub incarnation: u64,
    pub observed: Version,
    pub principal: Digest,
    pub id: Uuid,
    pub layout: Layout,
}

pub struct LayoutToken;

impl TokenPayload for LayoutToken {
    const PURPOSE: &'static str = "rtdb.read/reaction-layout/v1";
    const MAX_BYTES: usize = 76;

    fn invalid() -> Anomaly { DerivedReadToken::invalid() }
}

impl LayoutWitness {
    pub fn encode(&self) -> [u8; LayoutToken::MAX_BYTES] {
        let mut bytes = [0; LayoutToken::MAX_BYTES];
        bytes[..8].copy_from_slice(&self.incarnation.to_be_bytes());
        bytes[8..16].copy_from_slice(&self.observed.0.to_be_bytes());
        bytes[16..48].copy_from_slice(&self.principal);
        bytes[48..64].copy_from_slice(self.id.as_bytes());
        bytes[64..72].copy_from_slice(&self.layout.generation.0.to_be_bytes());
        bytes[72..].copy_from_slice(&self.layout.count.get().to_be_bytes());
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let fields = || {
            let (incarnation, rest) = bytes.split_first_chunk::<8>()?;
            let (observed, rest) = rest.split_first_chunk::<8>()?;
            let (principal, rest) = rest.split_first_chunk::<32>()?;
            let (id, rest) = rest.split_first_chunk::<16>()?;
            let (generation, count) = rest.split_first_chunk::<8>()?;
            Some((incarnation, observed, *principal, Uuid::from_bytes(*id), generation, <[u8; 4]>::try_from(count).ok()?))
        };
        let (incarnation, observed, principal, id, generation, count) = fields().ok_or_else(LayoutToken::invalid)?;
        let incarnation = u64::from_be_bytes(*incarnation);
        let observed = Version(u64::from_be_bytes(*observed));
        let generation = Version(u64::from_be_bytes(*generation));
        let count = u32::from_be_bytes(count);
        let count = LaneCount::try_from(count).map_err(|_| LayoutToken::invalid())?;
        if id.is_nil() || generation == Version(0) || generation > observed {
            return Err(LayoutToken::invalid());
        }
        Ok(Self { incarnation, observed, principal, id, layout: Layout { generation, count } })
    }
}
