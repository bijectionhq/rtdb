//! Passive derived state of one resolved address at one cut.
//! Routing uses the highest differing bit in signed order. A subtree wholly inside
//! a query remains a subtree after restriction, independent of edit or block order.
use std::sync::Arc;

use {rtdb_storage_encoding::{coord::Version, key_id::KeyId}, rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_domain::scope::RowAccess};
use sha2::{Digest, Sha256};

use super::{Address, Admission, AnswerErasure, Reduction, Sample, verdict::{Judged, Run, ends_at, first_end, judged, last_end, stands}};
use rtdb_series::instant::Op;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod range_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod range_w40_step;
use range_step::Place;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    lo: i64,
    hi: i64,
}

impl Span {
    pub fn new(lo: i64, hi: i64) -> Option<Self> {
        range_step::is_range(lo, hi).then_some(Self { lo, hi })
    }

    pub fn split(self, right_start: i64) -> Option<(Self, Self)> {
        let hi = range_step::left_end(self.lo, self.hi, right_start)?;
        Some((Self { hi, ..self }, Self { lo: right_start, ..self }))
    }

    pub fn join(self, right: Self) -> Option<Self> {
        range_step::adjoins(self.hi, right.lo).then_some(Self { lo: self.lo, hi: right.hi })
    }

    fn excludes(self, other: Self) -> bool { range_step::excludes(self.ends(), other.ends()) }
    fn contains(self, other: Self) -> bool { range_step::contains(self.ends(), other.ends()) }
    fn ends(self) -> (i64, i64) { (self.lo, self.hi) }

    // A staged neighbour can split this prefix even outside its occupied
    // extrema (e.g. inserting 3 beside the subtree [0, 2]).
    fn intact_in(self, gap: Self, window: Self) -> bool {
        gap.contains(self)
            && (gap.lo == window.lo || range_step::splits_off(shared(self.lo, gap.lo - 1), self.depth()))
            && (gap.hi == window.hi || range_step::splits_off(shared(self.hi, gap.hi + 1), self.depth()))
    }

    fn depth(self) -> u32 { shared(self.lo, self.hi) }
}

/// The bits that two instants share, from the highest one down.
fn shared(one: i64, other: i64) -> u32 { (one ^ other).leading_zeros() }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Piece {
    span: Span,
    hash: [u8; 32],
}

fn field(hash: &mut Sha256, bytes: &[u8]) {
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
}

impl Piece {
    fn leaf(version: Version, sample: &Sample, value_id: &[u8]) -> Self {
        let Sample { at_micros, accepted_micros, expires_after_micros, expires_micros, value: _, label, units } = sample;
        let mut hash = Sha256::new_with_prefix(b"rtdb.instant.leaf/v2\0");
        hash.update(version.0.to_be_bytes());
        let at = *at_micros;
        hash.update(at.to_be_bytes());
        for value in [accepted_micros, expires_micros, expires_after_micros] {
            hash.update([u8::from(value.is_some())]);
            if let Some(value) = value { hash.update(value.to_be_bytes()); }
        }
        field(&mut hash, value_id);
        field(&mut hash, label);
        for unit in units { field(&mut hash, unit); }
        Self { span: Span { lo: at, hi: at }, hash: hash.finalize().into() }
    }

    fn branch(self, right: Self) -> Self {
        let span = Span { lo: self.span.lo, hi: right.span.hi };
        let hash = Sha256::new_with_prefix(b"rtdb.instant.branch/v1\0")
            .chain_update(self.hash).chain_update(right.hash).finalize().into();
        Self { span, hash }
    }
}

/// Sorted scan and indexed restriction use the same canonical radix shape.
/// Pending separators have strictly increasing prefix lengths (at most 64).
#[derive(Default)]
pub struct Stream {
    descending: bool,
    lower: Vec<Piece>,
    top: Option<Piece>,
}

impl Stream {
    pub(super) fn ordered(descending: bool) -> Self { Self { descending, ..Self::default() } }

    pub fn push(&mut self, version: Version, sample: &Sample) {
        self.push_value(version, sample, &<[u8; 32]>::from(Sha256::digest(&sample.value)));
    }

    pub(super) fn push_value(&mut self, version: Version, sample: &Sample, value_id: &[u8]) {
        let mut piece = Piece::leaf(version, sample, value_id);
        // Complementing signed keys reverses order and preserves every radix split.
        // Keep the original leaf hash and restore child order at each merge.
        if self.descending { piece.span = Span { lo: !sample.at_micros, hi: !sample.at_micros }; }
        self.append(piece);
    }

    fn merge(descending: bool, previous: Piece, top: Piece) -> Piece {
        if !descending { return previous.branch(top); }
        Piece { span: Span { lo: previous.span.lo, hi: top.span.hi }, hash: top.branch(previous).hash }
    }

    fn append_run<'a>(
        &mut self, node: &Node, units: &[KeyId], policy: Judged,
        staged: &mut std::iter::Peekable<impl Iterator<Item = &'a Sample>>,
        erasure: &mut AnswerErasure, budget: &mut impl Admission,
    ) -> Result<Visit> {
        match policy {
            Judged::Unseen => Ok(Visit::Done),
            Judged::Mixed => Ok(Visit::Descend),
            Judged::Seen => self.append_seen(node.piece, units, staged, erasure, budget),
        }
    }

    fn append_seen<'a>(
        &mut self, piece: Piece, units: &[KeyId], staged: &mut std::iter::Peekable<impl Iterator<Item = &'a Sample>>,
        erasure: &mut AnswerErasure, budget: &mut impl Admission,
    ) -> Result<Visit> {
        while let Some(row) = staged.next_if(|row| range_step::precedes(row.at_micros, piece.span.lo)) {
            self.push(Version(0), row);
        }
        units.iter().try_for_each(|&unit| erasure.add_unit_digest(unit, budget))?;
        self.append(piece);
        Ok(Visit::Done)
    }

    fn append(&mut self, piece: Piece) {
        if let Some(mut top) = self.top.take() {
            let last = top.span.hi;
            assert!(range_step::precedes(last, piece.span.lo), "series starts must be strictly ordered");
            let depth = shared(last, piece.span.lo);
            while let Some(previous) = self.lower.pop_if(|previous| !range_step::splits_off(shared(previous.span.hi, top.span.lo), depth)) {
                top = Self::merge(self.descending, previous, top);
            }
            self.lower.push(top);
        }
        self.top = Some(piece);
    }

    /// The authenticated query supplies the outer bounds and all vacant addresses.
    /// A physical key with no visible starts equals an absent physical key.
    pub fn commit(mut self, hash: &mut Sha256, key: &Address) {
        let Some(mut top) = self.top else { return };
        while let Some(previous) = self.lower.pop() { top = Self::merge(self.descending, previous, top); }
        field(hash, &key.0);
        field(hash, &key.1);
        hash.update(top.hash);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Node {
    piece: Piece,
    // None means heterogeneous. A leaf always supplies its exact unit set.
    units: Option<Arc<[KeyId]>>,
    // None denotes an unbounded deadline, later than every signed timestamp.
    earliest: Option<i64>,
    latest: Option<i64>,
    children: Option<(Arc<Node>, Arc<Node>)>,
}

enum Visit {
    Done,
    Descend,
}

impl Node {
    fn branch(left: Arc<Self>, right: Arc<Self>) -> Arc<Self> {
        Arc::new(Self {
            piece: left.piece.branch(right.piece),
            units: if left.units == right.units { left.units.clone() } else { None },
            earliest: first_end(left.earliest, right.earliest),
            latest: last_end(left.latest, right.latest),
            children: Some((left, right)),
        })
    }

    fn put(self: &Arc<Self>, leaf: Arc<Self>) -> Arc<Self> {
        let at = leaf.piece.span.lo;
        let span = self.piece.span;
        let common = shared(span.lo, at);
        match range_step::place(common, span.depth(), at, span.lo) {
            Place::Before => Self::branch(leaf, self.clone()),
            Place::After => Self::branch(self.clone(), leaf),
            Place::Below => self.put_below(leaf, common),
        }
    }

    fn put_below(&self, leaf: Arc<Self>, common: u32) -> Arc<Self> {
        match range_step::insert_left(common, self.piece.span.depth(), self.children.as_ref()) {
            None => leaf,
            Some((true, (left, right))) => Self::branch(left.put(leaf), right.clone()),
            Some((false, (left, right))) => Self::branch(left.clone(), right.put(leaf)),
        }
    }

    #[allow(clippy::expect_used, reason = "A leaf covers one address, which a window either contains or excludes.")]
    fn remove(self: &Arc<Self>, window: Span) -> Option<Arc<Self>> {
        if window.excludes(self.piece.span) { return Some(self.clone()); }
        if window.contains(self.piece.span) { return None; }
        let (left, right) = self.children.as_ref().expect("partial intersection requires a branch");
        match (left.remove(window), right.remove(window)) {
            (Some(l), Some(r)) => Some(Self::branch(l, r)),
            (l, r) => l.or(r),
        }
    }

    fn policy(&self, time: Timestamp, access: RowAccess, closed: &impl Fn(&KeyId) -> bool) -> Judged {
        let admitted = Some(access.is_allowed());
        let closed = self.units.as_ref().map(|units| range_step::asks_units(admitted) && units.iter().any(closed));
        judged(Run { admitted, closed, earliest: self.earliest, latest: self.latest }, time.0)
    }

    fn last(&self, overlay: &Reduction<&Sample>, lo: i64, hi: i64, policy: &impl Fn(&Node) -> Judged) -> Option<i64> {
        let span = self.piece.span;
        let (lo, hi) = range_w40_step::shared_range((lo, hi), span.ends())?;
        overlay.next_gap(lo, hi)?;
        match policy(self) {
            Judged::Unseen => return None,
            Judged::Seen if range_w40_step::is_last(hi, span.hi, overlay.masks(hi)) => return Some(hi),
            Judged::Seen | Judged::Mixed => {}
        }
        let (left, right) = self.children.as_ref()?;
        right.last(overlay, lo, hi, policy).or_else(|| left.last(overlay, lo, hi, policy))
    }

    fn visit(&self, window: Span, gap: Span, time: Timestamp, visit: &mut impl FnMut(&Self, &[KeyId]) -> Result<Visit>) -> Result<()> {
        let route = range_step::visit_run(
            gap.excludes(self.piece.span), stands(self.latest, time.0),
            self.piece.span.intact_in(gap, window), self.units.as_deref(),
        );
        match route {
            range_step::RunVisit::Skip => Ok(()),
            range_step::RunVisit::Offer(units) => self.offer(window, gap, time, units, visit),
            range_step::RunVisit::Split => self.descend(window, gap, time, visit),
        }
    }

    fn offer(
        &self, window: Span, gap: Span, time: Timestamp, units: &[KeyId],
        visit: &mut impl FnMut(&Self, &[KeyId]) -> Result<Visit>,
    ) -> Result<()> {
        match visit(self, units)? {
            Visit::Done => Ok(()),
            Visit::Descend => self.descend(window, gap, time, visit),
        }
    }

    fn descend(&self, window: Span, gap: Span, time: Timestamp, visit: &mut impl FnMut(&Self, &[KeyId]) -> Result<Visit>) -> Result<()> {
        let (left, right) = self.children.as_ref().ok_or_else(|| {
            super::invalid_predicate("A covered series leaf has exact policy and dependencies")
        })?;
        left.visit(window, gap, time, visit)?;
        right.visit(window, gap, time, visit)
    }
}

/// Clones share immutable subtrees. Install alongside the corresponding
/// resolved slots, and discard or rebuild on rewind, replacement and purge.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Index(Option<Arc<Node>>);

impl Index {
    pub fn put(&mut self, version: Version, sample: &Sample) {
        self.put_value(version, sample, &<[u8; 32]>::from(Sha256::digest(&sample.value)));
    }

    pub fn put_value(&mut self, version: Version, sample: &Sample, value_id: &[u8; 32]) {
        let deadline = ends_at(sample.expires_micros, sample.expires_after_micros);
        let leaf = Arc::new(Node {
            piece: Piece::leaf(version, sample, value_id),
            units: Some(sample.units.iter().map(|u| KeyId::of(u)).collect()),
            earliest: deadline,
            latest: deadline,
            children: None,
        });
        self.0 = Some(match &self.0 { Some(root) => root.put(leaf), None => leaf });
    }

    pub fn remove(&mut self, lo: i64, hi: i64) {
        if let Some(window) = Span::new(lo, hi) {
            self.0 = self.0.as_ref().and_then(|root| root.remove(window));
        }
    }

    pub fn apply(&mut self, version: Version, op: &Op) {
        if let Op::Put(sample) = op {
            self.put(version, sample);
        } else if let Some((lo, hi)) = op.extent() {
            self.remove(lo, hi);
        }
    }

    // Each surviving append lies inside exactly one displaced interval.
    // Walk the complement in order.
    fn gaps(&self, window: Span, overlay: &Reduction<&Sample>, time: Timestamp,
        mut visit: impl FnMut(&Node, &[KeyId]) -> Result<Visit>) -> Result<()> {
        let Some(root) = &self.0 else { return Ok(()) };
        let mut lo = window.lo;
        while let Some((first, last)) = overlay.next_gap(lo, window.hi) {
            root.visit(window, Span { lo: first, hi: last }, time, &mut visit)?;
            // A gap that ends inside the window ends before a displaced instant.
            let Some(next) = range_step::behind(last, window.hi) else { break };
            lo = next;
        }
        Ok(())
    }

    /// Locate the sole frame that can extend across the support boundary.
    /// Only the subsequent cover takes custody, including that frame exactly once.
    pub(super) fn predecessor(&self, overlay: &Reduction<&Sample>, lo: i64, hi: i64, time: Timestamp, access: RowAccess,
        closed: impl Fn(&KeyId) -> bool) -> Option<i64> {
        let staged = overlay.append.range(lo..=hi).rev().find_map(|(&at, row)|
            super::visible(row, time, access, &closed).then_some(at));
        self.0.as_ref().and_then(|root| root.last(overlay, staged.unwrap_or(lo), hi,
            &|node| node.policy(time, access, &closed))).or(staged)
    }

    /// The caller has already admitted every staged put and retained its units.
    /// Custody belongs to this selection alone, under one fixed closure mask.
    /// Admission failure discards the entire selection, including any partial union.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn cover(
        &self, overlay: &Reduction<&Sample>, lo: i64, hi: i64, time: Timestamp, access: RowAccess,
        closed: impl Fn(&KeyId) -> bool, erasure: &mut AnswerErasure, budget: &mut impl Admission,
    ) -> Result<Stream> {
        let mut stream = Stream::default();
        let Some(window) = Span::new(lo, hi) else { return Ok(stream) };
        let mut staged = overlay.append.range(lo..=hi).map(|(_, &row)| row)
            .filter(|row| super::visible(row, time, access, &closed)).peekable();
        self.gaps(window, overlay, time, |node, units| {
            let policy = node.policy(time, access, &|unit| range_step::check_closed(erasure.contains_unit(unit)) && closed(unit));
            stream.append_run(node, units, policy, &mut staged, erasure, budget)
        })?;
        staged.for_each(|row| stream.push(Version(0), row));
        Ok(stream)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::workspace::Workspace;

    fn sample(at_micros: i64) -> Sample {
        Sample {
            at_micros, accepted_micros: Some(3), expires_after_micros: None, expires_micros: None,
            value: vec![8], label: vec![9], units: [vec![1; 8]].into(),
        }
    }

    fn digest(stream: Stream) -> [u8; 32] {
        let mut hash = Sha256::new();
        stream.commit(&mut hash, &(vec![1], vec![2]));
        hash.finalize().into()
    }

    fn cover(index: &Index, lo: i64, hi: i64) -> Stream {
        index.cover(&Reduction::default(), lo, hi, Timestamp(4), RowAccess::All, |_| false,
            &mut AnswerErasure::default(), &mut Workspace::unlimited()).unwrap()
    }

    #[test]
    fn signed_restrictions_and_adjacent_covers_match_sorted_scan() {
        let keys = [i64::MIN, -9, -8, -1, 0, 1, 3, 5, 6, 8, i64::MAX];
        let mut index = Index::default();
        for at in keys.into_iter().rev() { index.put(Version(7), &sample(at)); }
        for lo in keys {
            for hi in keys {
                let Some(span) = Span::new(lo, hi) else { continue };
                let mut scan = Stream::default();
                for at in keys {
                    if lo <= at && at <= hi { scan.push(Version(7), &sample(at)); }
                }
                let expected = digest(scan);
                assert_eq!(digest(cover(&index, lo, hi)), expected);
                for mid in keys {
                    let Some((a, b)) = span.split(mid) else { continue };
                    assert_eq!(a.join(b), Some(span));
                    let mut joined = Stream::default();
                    for part in [a, b] {
                        index.0.as_ref().unwrap().visit(span, part, Timestamp(4), &mut |node, _| {
                            joined.append(node.piece);
                            Ok(Visit::Done)
                        }).unwrap();
                    }
                    assert_eq!(digest(joined), expected);
                }
            }
        }
        assert!(Span::new(-1, -1).unwrap().join(Span::new(1, 1).unwrap()).is_none());
        assert!(Span::new(0, i64::MAX).unwrap().join(Span::new(i64::MIN, -1).unwrap()).is_none());
        assert_eq!(digest(cover(&index, 9, 10)), digest(Stream::default()));
    }

    #[test]
    fn replacement_and_span_update_preserve_old_root_and_distinguish_origin() {
        let mut index = Index::default();
        for at in [-1, 0, 1] { index.put(Version(2), &sample(at)); }
        let held = index.clone();
        let before = digest(cover(&index, -1, 1));
        index.apply(Version(3), &Op::Put(sample(0)));
        assert_ne!(before, digest(cover(&index, -1, 1)));
        assert_eq!(before, digest(cover(&held, -1, 1)));
        index.apply(Version(4), &Op::Span { from: -1, to: Some(1) });
        assert_eq!(digest(cover(&index, -1, 1)), digest(cover(&held, 1, 1)));
        index.apply(Version(5), &Op::Point(1));
        assert_eq!(index, Index::default());
    }

    #[test]
    fn shared_units_are_checked_once_and_staged_origins_survive_composition() {
        let mut index = Index::default();
        for at in 0..256 { index.put(Version(7), &sample(at)); }
        let visits = std::cell::Cell::new(0);
        let mut budget = Workspace::unlimited();
        let held = index.cover(&Reduction::default(), 0, 255, Timestamp(5), RowAccess::All, |_| {
            visits.set(visits.get() + 1);
            false
        }, &mut AnswerErasure::default(), &mut budget).unwrap();
        assert_eq!(visits.get(), 1);
        assert_eq!(budget.charged(), std::mem::size_of::<KeyId>() as u64);

        let mut staged = Stream::default();
        for at in 0..256 {
            staged.push(if at == 255 { Version(0) } else { Version(7) }, &sample(at));
        }
        let staged = digest(staged);
        assert_ne!(digest(held), staged);
        let mut overlay = index.clone();
        overlay.apply(Version(0), &Op::Point(255));
        overlay.apply(Version(0), &Op::Put(sample(255)));
        assert_eq!(digest(cover(&overlay, 0, 255)), staged);
        assert_eq!(digest(cover(&index, 0, 254)), digest(cover(&overlay, 0, 254)));
    }

    #[test]
    fn latest_expiry_prunes_mixed_units_but_an_unbounded_replacement_reopens_the_path() {
        let mut index = Index::default();
        for at in 0..256 {
            let mut row = sample(at);
            row.units = [vec![at as u8; 8]].into();
            row.expires_micros = Some(3 + at % 2);
            index.put(Version(1), &row);
        }
        let window = Span::new(0, 255).unwrap();
        index.gaps(window, &Reduction::default(), Timestamp(4), |_, _| panic!("expired run")).unwrap();
        let held = index.clone();
        let survivor = sample(255);
        index.put(Version(2), &survivor);
        let mut expected = Stream::default();
        expected.push(Version(2), &survivor);
        assert_eq!(digest(cover(&index, 0, 255)), digest(expected));
        assert_eq!(digest(cover(&held, 0, 255)), digest(Stream::default()));
        index.remove(255, 255);
        assert_eq!(index.0.as_ref().unwrap().latest, Some(4));
    }

    #[test]
    fn closure_expiry_and_labels_exclude_only_the_withheld_leaf() {
        let mut index = Index::default();
        index.put(Version(1), &sample(0));
        let mut last = sample(10);
        last.expires_micros = Some(6);
        last.units = [vec![2; 8]].into();
        last.label = vec![3];
        index.put(Version(1), &last);
        let unit = KeyId::of(&[2; 8]);
        let mut held = AnswerErasure::default();
        let mut budget = Workspace::unlimited();
        for (now, access, close) in [(6, RowAccess::All, false), (5, RowAccess::All, true)] {
            let mut custody = AnswerErasure::default();
            let mut account = Workspace::unlimited();
            let selected = index.cover(&Reduction::default(), 0, 10, Timestamp(now), access, |u| close && *u == unit,
                &mut custody, &mut account).unwrap();
            assert_eq!(digest(selected), digest(cover(&index, 0, 0)));
            assert_eq!(index.predecessor(&Reduction::default(), 0, 10, Timestamp(now), access,
                |u| close && *u == unit), Some(0));
            assert!(!custody.contains_unit(&unit));
            assert!(custody.contains_unit(&KeyId::of(&[1; 8])));
            assert_eq!(account.peak(), std::mem::size_of::<KeyId>() as u64);
        }
        assert!(index.cover(&Reduction::default(), 0, 10, Timestamp(5), RowAccess::All, |_| false,
            &mut held, &mut Workspace::new(0)).is_err());
        assert_eq!(held, AnswerErasure::default());
        index.cover(&Reduction::default(), 0, 10, Timestamp(5), RowAccess::All, |_| false,
            &mut held, &mut budget).unwrap();
        assert!(held.intersects(|u| *u == unit, |_, _| false));
        assert_eq!(budget.charged(), 2 * std::mem::size_of::<KeyId>() as u64);
    }
}
