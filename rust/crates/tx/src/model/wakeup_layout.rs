//! Sealed evidence of a keyed enrollment at one deadline root.

use rtdb_index::guard_token::GuardToken;
use rtdb_keys::tokens::TokenKeyRing;
use rtdb_typed::{changes::lanes::Layout, submit::wakeup_lane::LayoutToken};
use rtdb_unit_store::crypt::tokens::{self, TokenIssuer};
use rtdb_value::{coord::TimedCut, error::Result, hash::Digest};
use uuid::Uuid;

pub use rtdb_typed::submit::wakeup_lane::LayoutRead;
pub(crate) use rtdb_typed::submit::wakeup_lane::LayoutWitness;

pub fn seal_layout_read(
    issuer: &TokenIssuer, cut: TimedCut, incarnation: u64, principal: Digest, id: Uuid, layout: Layout,
) -> Result<LayoutRead> {
    let evidence = LayoutWitness { incarnation, observed: cut.basis.version(), principal, id, layout };
    let witness = GuardToken::sealed(issuer.seal_read_token::<LayoutToken>(&evidence.encode())?).encode();
    Ok(LayoutRead { cut, layout, witness })
}

pub(crate) async fn open_layout_witness(database: Uuid, keys: &dyn TokenKeyRing, sealed: &[u8]) -> Result<LayoutWitness> {
    let bytes = tokens::open_read_token::<LayoutToken>(database, keys, GuardToken::open(sealed)?).await?;
    LayoutWitness::decode(&bytes)
}
