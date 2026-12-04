use rtdb_types::{Timestamp, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};

/// An applied transaction cut: the position a request reads or writes at, and its system time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cut {
    pub basis: Basis,
    pub system_time: Timestamp,
}
