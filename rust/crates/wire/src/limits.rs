//! The bounds and the names that every end of a protocol of RTDB shares. A server and its clients take them from here, so
//! neither refuses what the other may send.

/// The largest message of gRPC that a service of RTDB sends or takes, unless the service states a smaller one of its own.
pub const MAX_MESSAGE_BYTES: usize = 64 << 20;

/// The key in the metadata of an Arrow schema that holds the position which its batches were read at.
pub const POSITION_METADATA_KEY: &str = "rtdb.position";
