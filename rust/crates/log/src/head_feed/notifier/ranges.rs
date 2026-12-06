use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Bound::{Excluded, Unbounded};

use tokio::sync::watch;

use crate::feed_key::FeedInterval;

type Endpoint = (Vec<u8>, u64, usize);
type Endpoints = BTreeSet<Endpoint>;

#[derive(Default)]
pub struct IntervalIndex {
    splits: HashMap<String, Split>,
    unbounded: Endpoints,
    starts: Endpoints,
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

impl IntervalIndex {
    pub fn insert(&mut self, id: u64, ordinal: usize, range: &FeedInterval) {
        let start = (range.start.clone(), id, ordinal);
        self.starts.insert(start.clone());
        if let Some(end) = &range.end {
            let at = self.splits.entry(split_at(&range.start, end)).or_default();
            at.starts.insert(start);
            at.ends.insert((end.clone(), id, ordinal));
        } else {
            self.unbounded.insert(start);
        }
    }

    pub fn remove(&mut self, id: u64, ordinal: usize, range: &FeedInterval) {
        let start = (range.start.clone(), id, ordinal);
        self.starts.remove(&start);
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

    pub fn is_empty(&self) -> bool { self.starts.is_empty() }

    pub fn visit_matching(&self, key: &[u8], mut visit: impl FnMut(u64)) {
        let bound = (key.to_vec(), u64::MAX, usize::MAX);
        for (_, id, _) in self.unbounded.range(..=bound.clone()) { visit(*id); }
        let bits = path(key);
        for (depth, bit) in bits.bytes().enumerate() {
            let Some(split) = self.splits.get(&bits[..depth]) else { continue; };
            // Every interval here crosses this bit, so only the endpoint on the query side can exclude the key.
            if bit == b'0' {
                for (_, id, _) in split.starts.range(..=bound.clone()) { visit(*id); }
            } else {
                for (_, id, _) in split.ends.range((Excluded(bound.clone()), Unbounded)) { visit(*id); }
            }
        }
    }

    pub fn visit_intersecting(&self, interval: &FeedInterval, mut visit: impl FnMut(u64)) {
        if !interval.valid() { return; }
        self.visit_matching(&interval.start, &mut visit);
        let lower = Excluded((interval.start.clone(), u64::MAX, usize::MAX));
        let upper = match &interval.end {
            Some(end) => Excluded((end.clone(), 0, 0)),
            None => Unbounded,
        };
        for (_, id, _) in self.starts.range((lower, upper)) {
            visit(*id);
        }
    }

    pub fn visit_all(&self, mut visit: impl FnMut(u64)) {
        for (_, id, _) in &self.starts { visit(*id); }
    }
}

#[derive(Default)]
pub(super) struct RangeListeners {
    index: IntervalIndex,
    senders: HashMap<u64, (usize, watch::Sender<()>)>,
}

impl RangeListeners {
    pub(super) fn insert(&mut self, id: u64, ordinal: usize, range: &FeedInterval, wake: watch::Sender<()>) {
        self.index.insert(id, ordinal, range);
        self.senders.entry(id).and_modify(|(count, _)| *count += 1).or_insert((1, wake));
    }

    pub(super) fn remove(&mut self, id: u64, ordinal: usize, range: &FeedInterval) {
        self.index.remove(id, ordinal, range);
        if let Some((count, _)) = self.senders.get_mut(&id) {
            *count = count.saturating_sub(1);
            if *count == 0 { self.senders.remove(&id); }
        }
    }

    pub(super) fn is_empty(&self) -> bool { self.index.is_empty() }

    pub(super) fn wake<'a>(&self, keys: impl IntoIterator<Item = &'a [u8]>) {
        let mut matched = HashSet::new();
        for key in keys {
            self.index.visit_matching(key, |id| { matched.insert(id); });
        }
        self.notify(matched);
    }

    pub(super) fn wake_intersecting(&self, interval: &FeedInterval) {
        let mut matched = HashSet::new();
        self.index.visit_intersecting(interval, |id| { matched.insert(id); });
        self.notify(matched);
    }

    pub(super) fn wake_all(&self) {
        for (_, wake) in self.senders.values() { wake.send_replace(()); }
    }

    fn notify(&self, ids: HashSet<u64>) {
        for id in ids {
            if let Some((_, wake)) = self.senders.get(&id) { wake.send_replace(()); }
        }
    }
}
