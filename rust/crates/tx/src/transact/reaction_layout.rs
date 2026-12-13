//! Sealed evidence of a keyed enrollment at one deadline root.

use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
use rtdb_keys::tokens::TokenKeyRing;
use rtdb_typed::changes::lanes::{LaneCount, Layout};
use rtdb_unit_store::crypt::tokens::{self, TokenIssuer};
use rtdb_value::{coord::{TimedCut, Version}, error::{Anomaly, Result}, hash::Digest};
use uuid::Uuid;

pub struct LayoutRead {
    pub cut: TimedCut,
    pub layout: Layout,
    pub witness: Vec<u8>,
}

#[derive(Clone, Debug)]
pub(super) struct LayoutWitness {
    pub incarnation: u64,
    pub observed: Version,
    pub principal: Digest,
    pub id: Uuid,
    pub layout: Layout,
}

struct LayoutToken;

impl TokenPayload for LayoutToken {
    const PURPOSE: &'static str = "rtdb.read/reaction-layout/v1";
    const MAX_BYTES: usize = 76;

    fn invalid() -> Anomaly { DerivedReadToken::invalid() }
}

pub fn seal_layout_read(
    issuer: &TokenIssuer, cut: TimedCut, incarnation: u64, principal: Digest, id: Uuid, layout: Layout,
) -> Result<LayoutRead> {
    let mut payload = Vec::with_capacity(LayoutToken::MAX_BYTES);
    payload.extend_from_slice(&incarnation.to_be_bytes());
    payload.extend_from_slice(&cut.basis.position().to_be_bytes());
    payload.extend_from_slice(&principal);
    payload.extend_from_slice(id.as_bytes());
    payload.extend_from_slice(&layout.generation.0.to_be_bytes());
    payload.extend_from_slice(&layout.count.get().to_be_bytes());
    let witness = issuer.seal_read_token::<LayoutToken>(&payload)?;
    Ok(LayoutRead { cut, layout, witness })
}

impl LayoutWitness {
    pub(super) async fn open(database: Uuid, keys: &dyn TokenKeyRing, sealed: &[u8]) -> Result<Self> {
        let bytes = tokens::open_read_token::<LayoutToken>(database, keys, sealed).await?;
        if bytes.len() != LayoutToken::MAX_BYTES { return Err(LayoutToken::invalid()); }
        let at = |offset| u64::from_be_bytes(bytes[offset..offset + 8].try_into().expect("fixed layout witness width"));
        let incarnation = at(0);
        let observed = Version(at(8));
        let principal = bytes[16..48].try_into().expect("fixed layout witness principal");
        let id = Uuid::from_bytes(bytes[48..64].try_into().expect("fixed layout witness ID"));
        let generation = Version(at(64));
        let count = u32::from_be_bytes(bytes[72..76].try_into().expect("fixed layout witness count"));
        let count = LaneCount::try_from(count).map_err(|_| LayoutToken::invalid())?;
        if id.is_nil() || generation == Version(0) || generation > observed {
            return Err(LayoutToken::invalid());
        }
        Ok(Self { incarnation, observed, principal, id, layout: Layout { generation, count } })
    }
}
