//! TinyLFU's one-bit doorkeeper and four rows of packed 4-bit counters.

#![allow(unexpected_cfgs)]

use std::hash::{DefaultHasher, Hash, Hasher};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cms_step;

const ROWS: usize = 4;
const MAX_COUNT: u8 = 0x0f;

pub(crate) struct CountMinSketch {
    seen: Vec<u8>,
    rows: [Vec<u8>; ROWS],
    samples: usize,
    period: usize,
}

impl CountMinSketch {
    pub(crate) fn new(frames: usize) -> Self {
        // The pool bounds frames by the addressable number of 4 KiB pages.
        let width = cms_step::width(frames);
        Self {
            seen: vec![0; width],
            rows: std::array::from_fn(|_| vec![0; width / 2]),
            samples: 0,
            period: cms_step::period(frames),
        }
    }

    fn door(&self, key: &impl Hash) -> (usize, DefaultHasher) {
        let mut hash = DefaultHasher::new();
        key.hash(&mut hash);
        let bit = cms_step::place_of(hash.finish() as usize, cms_step::door_bits(self.seen.len()));
        (bit, hash)
    }

    fn columns(&self, mut hash: DefaultHasher) -> [usize; ROWS] {
        // Distinct suffix lengths give repeatable positions without hashing
        // a potentially long key once per row. First touches skip this work.
        let width = self.seen.len();
        std::array::from_fn(|_| {
            hash.write_u8(0);
            cms_step::place_of(hash.finish() as usize, width)
        })
    }

    pub(crate) fn record(&mut self, key: &impl Hash) {
        self.age();
        let (door, hash) = self.door(key);
        if !self.open(door) {
            self.count(hash);
        }
    }

    /// Ages the sketch where its period is over, and counts the touch.
    fn age(&mut self) {
        if cms_step::is_over(self.samples, self.period) {
            self.seen.fill(0);
            for byte in self.rows.iter_mut().flatten() {
                *byte = cms_step::halved(*byte);
            }
        }
        self.samples = cms_step::next_sample(self.samples, self.period);
    }

    /// Whether this was the first touch of `door`, which then stays open.
    fn open(&mut self, door: usize) -> bool {
        let Some(byte) = self.seen.get_mut(door / 8) else {
            return false;
        };
        let Some(opened) = cms_step::opened(*byte, door) else {
            return false;
        };
        *byte = opened;
        true
    }

    fn count(&mut self, hash: DefaultHasher) {
        let columns = self.columns(hash);
        for (row, column) in self.rows.iter_mut().zip(columns) {
            if let Some(byte) = row.get_mut(column / 2) {
                *byte = cms_step::counted(*byte, column);
            }
        }
    }

    pub(crate) fn estimate(&self, key: &impl Hash) -> u8 {
        let (door, hash) = self.door(key);
        let first = self
            .seen
            .get(door / 8)
            .map_or(0, |&byte| cms_step::seen_bit(byte, door));
        let mut minimum = MAX_COUNT;
        for (row, column) in self.rows.iter().zip(self.columns(hash)) {
            if let Some(&byte) = row.get(column / 2) {
                minimum = cms_step::least(minimum, cms_step::count_at(byte, column));
            }
        }
        cms_step::estimated(first, minimum)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_touch_saturation_and_aging() {
        let mut sketch = CountMinSketch::new(4);
        assert_eq!(sketch.estimate(&7), 0);
        sketch.record(&7);
        assert_eq!(sketch.estimate(&7), 1);
        assert!(sketch.rows.iter().flatten().all(|&byte| byte == 0));

        for _ in 1..40 {
            sketch.record(&7);
        }
        assert_eq!(sketch.estimate(&7), 15);
        for row in &sketch.rows {
            assert_eq!(row.iter().filter(|&&byte| byte != 0).count(), 1);
            assert!(row.iter().all(|&byte| matches!(byte, 0 | 0x0f | 0xf0)));
        }
        // The new period clears the door, halves 15 to 7, then sets the door.
        sketch.record(&7);
        assert_eq!(sketch.estimate(&7), 8);
    }
}
