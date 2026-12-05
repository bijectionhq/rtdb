use {rtdb_value::{timestamp::Timestamp, position::WireBasis as Basis}, crate::store_watch_drain::Proof as WatchDrainProof};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreWatchReceiver {
    pub session: [u8; 16],
    pub drain_key: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreVersionHoldKey {
    pub basis: Basis,
    pub id: [u8; 16],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreVersionHold {
    pub key: StoreVersionHoldKey,
    pub expires_at: Timestamp,
    pub change_history: bool,
}

#[derive(Clone, Copy, Debug)]
pub enum StoreVersionHoldRequest {
    Retain { basis: Basis, expires_at: Timestamp, change_history: bool },
    Reopen(StoreVersionHoldKey),
    Release(StoreVersionHoldKey),
    DrainWatch { key: StoreVersionHoldKey, proof: WatchDrainProof },
}

impl StoreVersionHoldRequest {
    pub fn basis(self) -> Basis {
        match self {
            Self::Retain { basis, .. } => basis,
            Self::Reopen(key) | Self::Release(key) | Self::DrainWatch { key, .. } => key.basis,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreVersionHoldReply {
    Held(StoreVersionHold),
    Released(StoreVersionHoldKey),
    WatchDrained { key: StoreVersionHoldKey, receiver: [u8; 16] },
}

#[cfg(test)]
#[test]
fn store_drain_request_reports_its_held_basis() {
    let basis = Basis::new([2; 16], 11);
    let key = StoreVersionHoldKey { basis, id: [4; 16] };
    let proof = WatchDrainProof { receiver: [6; 16], signature: [8; 64] };
    assert_eq!(StoreVersionHoldRequest::DrainWatch { key, proof }.basis(), basis);
}
