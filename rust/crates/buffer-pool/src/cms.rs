//! TinyLFU's one-bit doorkeeper and four rows of packed 4-bit counters.

use std::hash::{DefaultHasher, Hash, Hasher};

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
        let width = (4 * frames).max(64);
        Self {
            seen: vec![0; width],
            rows: std::array::from_fn(|_| vec![0; width / 2]),
            samples: 0,
            period: 10 * frames,
        }
    }

    fn door(&self, key: &impl Hash) -> (usize, DefaultHasher) {
        let mut hash = DefaultHasher::new();
        key.hash(&mut hash);
        let bit = hash.finish() as usize % (8 * self.seen.len());
        (bit, hash)
    }

    fn columns(&self, mut hash: DefaultHasher) -> [usize; ROWS] {
        // Distinct suffix lengths give repeatable positions without hashing
        // a potentially long key once per row. First touches skip this work.
        let width = self.seen.len();
        std::array::from_fn(|_| {
            hash.write_u8(0);
            hash.finish() as usize % width
        })
    }

    pub(crate) fn record(&mut self, key: &impl Hash) {
        if self.samples == self.period {
            self.samples = 0;
            self.seen.fill(0);
            for byte in self.rows.iter_mut().flatten() {
                // Remove the low bit of each nibble before shifting.
                *byte = (*byte & 0xee) >> 1;
            }
        }
        self.samples += 1;

        let (door, hash) = self.door(key);
        if let Some(byte) = self.seen.get_mut(door / 8) {
            let bit = 1 << (door % 8);
            if *byte & bit == 0 {
                *byte |= bit;
                return;
            }
        }
        let columns = self.columns(hash);
        for (row, column) in self.rows.iter_mut().zip(columns) {
            let shift = 4 * (column % 2);
            if let Some(byte) = row.get_mut(column / 2)
                && ((*byte >> shift) & MAX_COUNT) < MAX_COUNT
            {
                *byte += 1 << shift;
            }
        }
    }

    pub(crate) fn estimate(&self, key: &impl Hash) -> u8 {
        let (door, hash) = self.door(key);
        let first = self
            .seen
            .get(door / 8)
            .map_or(0, |&byte| (byte >> (door % 8)) & 1);
        let mut minimum = MAX_COUNT;
        for (row, column) in self.rows.iter().zip(self.columns(hash)) {
            if let Some(&byte) = row.get(column / 2) {
                minimum = minimum.min((byte >> (4 * (column % 2))) & MAX_COUNT);
            }
        }
        (first + minimum).min(MAX_COUNT)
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
