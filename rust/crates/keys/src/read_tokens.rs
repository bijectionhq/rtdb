use crate::tokens::TokenPayload;
use rtdb_value::error::{Anomaly, AnomalyCategory};
use rtdb_value::{timestamp::Timestamp, coord::Cut as Basis};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PageToken {
    pub basis: Basis,
    pub clock: Timestamp,
    pub offset: u64,
    pub request: [u8; 32],
}

impl TokenPayload for PageToken {
    const PURPOSE: &'static str = "rtdb.read/page";
    const MAX_BYTES: usize = Basis::WIDTH + 8 + 8 + 32 + 8;

    fn invalid() -> Anomaly {
        Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired", "Resume from a fresh query")
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CustodyReadProof {
    pub basis: Basis,
    pub key_generation: Option<u64>,
    pub expires_at: Timestamp,
    pub contributors: Vec<([u8; 16], [u8; 32])>,
    pub reviewed_source_sha256: Option<[u8; 32]>,
}
