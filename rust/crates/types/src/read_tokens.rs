use rtdb_value::{timestamp::Timestamp, position::WireBasis as Basis};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PageToken {
    pub basis: Basis,
    pub clock: Timestamp,
    pub offset: u64,
    pub request: [u8; 32],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CustodyReadProof {
    pub basis: Basis,
    pub key_generation: Option<u64>,
    pub expires_at: Timestamp,
    pub contributors: Vec<([u8; 16], [u8; 32])>,
    pub reviewed_source_sha256: Option<[u8; 32]>,
}
