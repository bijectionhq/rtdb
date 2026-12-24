// One record of each form that the derive writes, so its expansion is checked for a form that no stored record has yet.
use crate::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub enum Act {
    #[codec(tag = 4)]
    Idle,
    #[codec(tag = 9)]
    Moved { at: i64, by: u128, past: Vec<u16> },
    #[codec(tag = 0)]
    Counted(u32, bool, [u8; 3]),
}

#[derive(CanonicalCodec)]
pub enum Phase { Open, Closed }

#[derive(CanonicalCodec)]
#[codec(tag = 3)]
pub struct Versioned {
    pub first: u64,
    pub phase: Phase,
    pub acts: Vec<Act>,
    pub last: u64,
}

/// More fields than one proof should see at a time.
#[derive(CanonicalCodec)]
pub struct Wide {
    pub a: u64,
    pub b: [u8; 16],
    pub c: u32,
    pub d: i64,
    pub e: Phase,
    pub f: u128,
    pub g: bool,
    pub h: Vec<[u8; 32]>,
    pub i: u16,
}

/// A record that keeps its fields to itself.
#[derive(CanonicalCodec)]
struct Hidden {
    first: u64,
    more: Vec<u64>,
}

pub fn a_hidden_record_reads_back(first: u64) {
    let hidden = Hidden { first, more: Vec::new() };
    crate::laws::a_written_record_reads_back(&hidden);
}
