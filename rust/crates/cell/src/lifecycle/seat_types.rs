//! What a handoff leaves for the node that takes over.

/// What the record says of a database whose writer stopped for a handoff.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handed {
    pub version: u64,
    pub last_writer: [u8; 32],
}
