use serde::{Deserialize, Serialize};

/// A half-open window over the same keyed hash used for a typed row's placement coordinate.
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
