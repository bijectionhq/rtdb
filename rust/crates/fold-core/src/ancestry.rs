use serde::{Deserialize, Serialize};

/// A fork ancestor, and the position through which this database id's history is the ancestor's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ancestor {
    pub database_id: [u8; 16],
    pub forked_at: u64,
}
