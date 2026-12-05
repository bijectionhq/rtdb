use std::collections::{BTreeMap, HashMap};
use std::ops::Bound::{Excluded, Unbounded};

use tokio::sync::watch;

use crate::feed_key::FeedInterval;

type Endpoint = (Vec<u8>, u64, usize);
type Endpoints = BTreeMap<Endpoint, watch::Sender<()>>;

#[derive(Default)]
pub(super) struct RangeListeners {
    splits: HashMap<String, Split>,
    unbounded: Endpoints,
}

#[derive(Default)]
struct Split {
    starts: Endpoints,
    ends: Endpoints,
}

// The terminator sorts a key before any extension of it.
fn path(key: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut bits = String::new();
    for byte in key { write!(bits, "1{byte:08b}").expect("writing to a string"); }
    bits.push('0');
    bits
}

fn split_at(start: &[u8], end: &[u8]) -> String {
    let start = path(start);
    let common = start.bytes().zip(path(end).bytes()).take_while(|(a, b)| a == b).count();
    start[..common].to_owned()
}

impl RangeListeners {
    pub(super) fn insert(&mut self, id: u64, ordinal: usize, range: &FeedInterval, wake: watch::Sender<()>) {
        let start = (range.start.clone(), id, ordinal);
        if let Some(end) = &range.end {
            let at = self.splits.entry(split_at(&range.start, end)).or_default();
            at.starts.insert(start, wake.clone());
            at.ends.insert((end.clone(), id, ordinal), wake);
        } else {
            self.unbounded.insert(start, wake);
        }
    }

    pub(super) fn remove(&mut self, id: u64, ordinal: usize, range: &FeedInterval) {
        let start = (range.start.clone(), id, ordinal);
        if let Some(end) = &range.end {
            let prefix = split_at(&range.start, end);
            if let Some(at) = self.splits.get_mut(&prefix) {
                at.starts.remove(&start);
                at.ends.remove(&(end.clone(), id, ordinal));
                if at.starts.is_empty() { self.splits.remove(&prefix); }
            }
        } else {
            self.unbounded.remove(&start);
        }
    }

    pub(super) fn is_empty(&self) -> bool { self.splits.is_empty() && self.unbounded.is_empty() }

    pub(super) fn wake<'a>(&self, keys: impl IntoIterator<Item = &'a [u8]>) {
        let mut matched = HashMap::new();
        for key in keys {
            let bound = (key.to_vec(), u64::MAX, usize::MAX);
            for ((_, id, _), wake) in self.unbounded.range(..=bound.clone()) { matched.insert(*id, wake); }
            let bits = path(key);
            for (depth, bit) in bits.bytes().enumerate() {
                let Some(split) = self.splits.get(&bits[..depth]) else { continue; };
                // Every interval here crosses this bit, so only the endpoint on the query side can exclude the key.
                if bit == b'0' {
                    for ((_, id, _), wake) in split.starts.range(..=bound.clone()) { matched.insert(*id, wake); }
                } else {
                    for ((_, id, _), wake) in split.ends.range((Excluded(bound.clone()), Unbounded)) { matched.insert(*id, wake); }
                }
            }
        }
        for wake in matched.into_values() { wake.send_replace(()); }
    }

    pub(super) fn wake_all(&self) {
        let mut matched = HashMap::new();
        for ((_, id, _), wake) in self.unbounded.iter().chain(self.splits.values().flat_map(|split| split.starts.iter())) {
            matched.insert(*id, wake);
        }
        for wake in matched.into_values() { wake.send_replace(()); }
    }
}
