use serde::{Deserialize, Serialize};

/// A half-open window over the table's placement coordinate.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "(u32, u64)", into = "(u32, u64)")]
pub struct KeyHashRange {
    start: u32,
    end: u64,
}

impl KeyHashRange {
    pub fn new(start: u32, end: u64) -> Option<Self> {
        (u64::from(start) < end && end <= super::PLACE_CELLS).then_some(Self { start, end })
    }

    pub fn start(self) -> u32 { self.start }
    pub fn end(self) -> u64 { self.end }

    /// Lifts these coordinates into one physical place.
    pub fn in_place(self, prefix: [u8; 4]) -> super::CellRange {
        let start = u64::from(u32::from_be_bytes(prefix)) << 32;
        super::CellRange {
            start: start + u64::from(self.start),
            end: u64::try_from(u128::from(start) + u128::from(self.end)).ok(),
        }
    }

    /// Whether `coordinate` lies in the half-open window.
    pub fn contains(self, coordinate: u32) -> bool { self.start <= coordinate && u64::from(coordinate) < self.end }
}

impl TryFrom<(u32, u64)> for KeyHashRange {
    type Error = &'static str;

    fn try_from((start, end): (u32, u64)) -> std::result::Result<Self, Self::Error> {
        Self::new(start, end).ok_or("The hash range is outside the placement coordinate")
    }
}

impl From<KeyHashRange> for (u32, u64) {
    fn from(range: KeyHashRange) -> Self { (range.start, range.end) }
}
