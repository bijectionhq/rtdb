use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreWriterFence {
    pub epoch: u64,
    pub writer: Option<[u8; 16]>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreWriterClaim {
    pub fence: StoreWriterFence,
    pub generation: u64,
    pub claim: [u8; 16],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreWriterHandoff {
    pub operation: [u8; 16],
    pub predecessor: Option<[u8; 16]>,
    pub successor: Option<[u8; 16]>,
}

#[cfg(test)]
#[test]
fn store_writer_fence_retains_its_serialized_assignment() {
    let claim = StoreWriterClaim {
        fence: StoreWriterFence { epoch: 5, writer: Some([7; 16]) },
        generation: 9,
        claim: [11; 16],
    };
    let encoded = serde_json::to_value(claim).unwrap();
    assert_eq!(encoded, serde_json::json!({
        "fence": {"epoch": 5, "writer": vec![7; 16]},
        "generation": 9,
        "claim": vec![11; 16],
    }));
    assert_eq!(serde_json::from_value::<StoreWriterClaim>(encoded).unwrap(), claim);
}
