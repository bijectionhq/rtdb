//! Placement (SHARD-v1 §1, §7, §9): the map from places to `(shard, epoch)`. `HOME` is always home's; the 4-byte
//! prefix space of the placed tables is cut into spans, each owned by one shard.
//!
//! At N = 1 every span is home's and the placement names no other shard, so nothing is ever placed elsewhere.

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_value::id::Place;

use super::rng::Rng;

/// The prefixes `[start, end)` of the placed tables, `end` `None` reaching the top of the prefix space.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Span {
    pub start: u32,
    pub end: Option<u32>,
}

impl Span {
    /// The whole prefix space.
    pub const ALL: Self = Self { start: 0, end: None };

    pub fn contains(self, prefix: u32) -> bool {
        prefix >= self.start && self.end.is_none_or(|end| prefix < end)
    }

    /// Whether every prefix of `inner` is in `self`.
    pub fn covers(self, inner: Self) -> bool {
        inner.start >= self.start && match (self.end, inner.end) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(end), Some(inner_end)) => inner_end <= end,
        }
    }

    /// The two halves of `self` cut at `at`, `None` unless `at` falls strictly inside it.
    pub fn split(self, at: u32) -> Option<(Self, Self)> {
        if at <= self.start || self.end.is_some_and(|end| at >= end) { return None; }
        Some((Self { start: self.start, end: Some(at) }, Self { start: at, end: self.end }))
    }

    /// A prefix strictly inside `self` drawn from `rng`, `None` for a span of one prefix.
    pub fn cut_point(self, rng: &mut Rng) -> Option<u32> {
        let top = self.end.map_or(u64::from(u32::MAX) + 1, u64::from);
        let width = top - u64::from(self.start);
        if width < 2 { return None; }
        Some(self.start + 1 + rng.below(width - 1) as u32)
    }

    /// The span as the `Place` record names it.
    pub fn range(self) -> PlaceRange {
        PlaceRange::Prefixes { start: self.start.to_be_bytes(), end: self.end.map(u32::to_be_bytes) }
    }
}

/// A unit of ownership: `HOME`, or one span of the placed prefixes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Unit {
    Home,
    Span(Span),
}

impl Unit {
    pub fn holds(self, place: Place) -> bool {
        match (self, place) {
            (Self::Home, Place::Home) => true,
            (Self::Span(span), Place::At(prefix)) => span.contains(u32::from_be_bytes(prefix)),
            _ => false,
        }
    }

    pub fn range(self) -> PlaceRange {
        match self {
            Self::Home => PlaceRange::Home,
            Self::Span(span) => span.range(),
        }
    }
}

/// An owner: a shard under its epoch (V9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Owner {
    pub shard: ShardId,
    pub epoch: u64,
}

/// The placement: `HOME` and every span of the prefix space, each at one owner. The spans are sorted and cover the
/// prefix space exactly.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    home: Owner,
    spans: Vec<(Span, Owner)>,
}

impl Placement {
    /// N = 1: home owns `HOME` and the whole prefix space.
    pub fn single(home_epoch: u64) -> Self {
        let home = Owner { shard: ShardId::HOME, epoch: home_epoch };
        Self { home, spans: vec![(Span::ALL, home)] }
    }

    /// `shards` shards: home owns `HOME`, and the prefix space is cut at random into at least `shards` spans, each
    /// shard owning one or more of them. Every shard other than home starts at epoch 1.
    pub fn random(shards: u32, home_epoch: u64, rng: &mut Rng) -> Self {
        let mut placement = Self::single(home_epoch);
        if shards <= 1 { return placement; }
        let pieces = shards as usize + rng.index(shards as usize + 1);
        let mut cuts = BTreeSet::new();
        while cuts.len() + 1 < pieces {
            cuts.insert(1 + rng.below(u64::from(u32::MAX) - 1) as u32);
        }
        let mut bounds: Vec<u32> = vec![0];
        bounds.extend(cuts);
        let mut owners: Vec<u32> = (0..shards).collect();
        rng.shuffle(&mut owners);
        while owners.len() < bounds.len() {
            owners.push(rng.below(u64::from(shards)) as u32);
        }
        placement.spans = bounds.iter().enumerate().map(|(index, &start)| {
            let span = Span { start, end: bounds.get(index + 1).copied() };
            let shard = ShardId(owners[index]);
            let epoch = if shard == ShardId::HOME { home_epoch } else { 1 };
            (span, Owner { shard, epoch })
        }).collect();
        placement
    }

    pub fn home(&self) -> Owner {
        self.home
    }

    pub fn spans(&self) -> &[(Span, Owner)] {
        &self.spans
    }

    /// The owner of `place`.
    pub fn owner(&self, place: Place) -> Owner {
        match place {
            Place::Home => self.home,
            Place::At(prefix) => {
                let prefix = u32::from_be_bytes(prefix);
                self.spans.iter().find(|(span, _)| span.contains(prefix)).map(|(_, owner)| *owner)
                    .expect("the spans cover the prefix space")
            }
        }
    }

    /// The unit `place` falls in.
    pub fn unit(&self, place: Place) -> Unit {
        match place {
            Place::Home => Unit::Home,
            Place::At(prefix) => {
                let prefix = u32::from_be_bytes(prefix);
                self.spans.iter().find(|(span, _)| span.contains(prefix)).map(|(span, _)| Unit::Span(*span))
                    .expect("the spans cover the prefix space")
            }
        }
    }

    /// Every unit `shard` owns.
    pub fn units_of(&self, shard: ShardId) -> Vec<Unit> {
        let mut units = Vec::new();
        if self.home.shard == shard { units.push(Unit::Home); }
        units.extend(self.spans.iter().filter(|(_, owner)| owner.shard == shard).map(|(span, _)| Unit::Span(*span)));
        units
    }

    /// The epoch `shard` holds its places under, `None` for a shard that owns nothing.
    pub fn epoch(&self, shard: ShardId) -> Option<u64> {
        if shard == self.home.shard { return Some(self.home.epoch); }
        self.spans.iter().find(|(_, owner)| owner.shard == shard).map(|(_, owner)| owner.epoch)
    }

    /// Every shard that owns a place.
    pub fn shards(&self) -> BTreeSet<ShardId> {
        let mut shards = BTreeSet::from([self.home.shard]);
        shards.extend(self.spans.iter().map(|(_, owner)| owner.shard));
        shards
    }

    /// Hands `span` to `owner` (a `Place` record): the spans it cuts are split at its bounds.
    pub fn assign(&mut self, span: Span, owner: Owner) {
        let mut spans = Vec::with_capacity(self.spans.len() + 2);
        for (existing, held_by) in self.spans.drain(..) {
            let mut rest = Some(existing);
            if let Some(piece) = rest {
                if let Some((low, high)) = piece.split(span.start) {
                    spans.push((low, held_by));
                    rest = Some(high);
                }
            }
            if let (Some(piece), Some(end)) = (rest, span.end) {
                if let Some((low, high)) = piece.split(end) {
                    spans.push((low, held_by));
                    spans.push((high, held_by));
                    rest = None;
                }
            }
            if let Some(piece) = rest { spans.push((piece, held_by)); }
        }
        for (existing, held_by) in &mut spans {
            if span.covers(*existing) { *held_by = owner; }
        }
        spans.sort_by_key(|(span, _)| span.start);
        self.spans = spans;
    }

    /// Bumps `shard`'s epoch on every place it owns (a failover `Place`), and returns the new epoch.
    pub fn bump(&mut self, shard: ShardId) -> Option<u64> {
        let epoch = self.epoch(shard)?.checked_add(1)?;
        if self.home.shard == shard { self.home.epoch = epoch; }
        for (_, owner) in &mut self.spans {
            if owner.shard == shard { owner.epoch = epoch; }
        }
        Some(epoch)
    }

    /// Sets home's epoch (a new home's seal): home's own places carry the home epoch.
    pub fn set_home_epoch(&mut self, epoch: u64) {
        let shard = self.home.shard;
        self.home.epoch = epoch;
        for (_, owner) in &mut self.spans {
            if owner.shard == shard { owner.epoch = epoch; }
        }
    }
}
