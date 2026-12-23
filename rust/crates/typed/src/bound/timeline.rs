//! The timeline of a bound over a `Period` table: the bounded quantity of the stored rows as a function of valid time.
//!
//! A stored slice of quantity `q` over `[from, to)` raises the function by `q` at `from` and lowers it by `q` at `to`; an open end
//! never lowers it. The timeline holds the net change at each instant where it is not zero, so it is exactly the sum of the stored
//! slices. It holds no maximum: that is the declaration's.
//!
//! The changes lie in a radix tree over time, one row of `sys.bound_times` to a node. The first digit of an instant is its high
//! four bits and each later digit six. A range that holds at most [`LEAF`] change points is one leaf. A fuller range is an inner
//! node at the first digit its points differ in, with one child to each digit present, and the root alone lies at a fixed place.
//! The shape is a function of the change points alone, whatever order wrote them. Each child's [`Span`] lies in its parent, so
//! the greatest quantity over a range reads the nodes on the paths to its two ends, at most [`DEPTHS`] each.
//!
//! A node's key names the group and a time prefix, and nothing in it names an owner. A period owned elsewhere is a subtree: an
//! assignment of prefixes to owners kept beside the tree would move no stored entry.

pub(crate) mod span;
mod stored;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::{codec::{Committed, read_image}, framing::Framing, index_key::signed_order};
use span::Span;

/// The most change points one leaf holds.
pub const LEAF: usize = 64;

/// The digits of an instant: one of four bits, then ten of six.
pub const DEPTHS: u8 = 11;

/// An instant in the unsigned order of the tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct At(u64);

impl At {
    pub fn new(micros: i64) -> Self { Self(signed_order(micros)) }

    /// The order flips one bit, so it is its own inverse.
    pub fn micros(self) -> i64 { signed_order(self.0 as i64) as i64 }

    /// The digit at `depth`, below [`DEPTHS`].
    fn digit(self, depth: u8) -> u64 { self.0 >> (60 - 6 * u32::from(depth)) & if depth == 0 { 0xF } else { 0x3F } }
}

/// The range of instants that share the digits before `depth`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Place {
    depth: u8,
    first: At,
}

impl Place {
    pub const ROOT: Self = Self { depth: 0, first: At(0) };

    /// The bits of an instant the range leaves free.
    fn free(depth: u8) -> u64 {
        match depth {
            0 => u64::MAX,
            depth => (1 << (66 - 6 * u32::from(depth))) - 1,
        }
    }

    fn of(depth: u8, at: At) -> Self { Self { depth, first: At(at.0 & !Self::free(depth)) } }

    /// The range at the first digit two different instants disagree in.
    fn meet(a: At, b: At) -> Self {
        let high = 63 - (a.0 ^ b.0).leading_zeros();
        Self::of(if high >= 60 { 0 } else { ((59 - high) / 6 + 1) as u8 }, a)
    }

    fn last(self) -> At { At(self.first.0 | Self::free(self.depth)) }

    fn contains(self, at: At) -> bool { self.first <= at && at <= self.last() }

    /// The bytes that follow a group's identity in the node's key, in time order at each depth.
    pub fn to_bytes(self) -> [u8; 9] {
        let mut bytes = [self.depth; 9];
        bytes[1..].copy_from_slice(&self.first.0.to_be_bytes());
        bytes
    }

    /// The range that a stored child names, `None` where `first` is not its first instant.
    fn stored(depth: u8, first: At) -> Option<Self> {
        (depth <= DEPTHS && Self::of(depth, first).first == first).then_some(Self { depth, first })
    }
}

/// The nonzero net change at one instant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Point {
    pub at: At,
    pub change: i128,
}

/// A child of an inner node. It is a leaf exactly when it holds at most [`LEAF`] points.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Child {
    place: Place,
    span: Span,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Node {
    Leaf(Vec<Point>),
    Inner(Vec<Child>),
}

impl Node {
    fn span(&self) -> Option<Span> {
        let mut spans: Box<dyn Iterator<Item = Span> + '_> = match self {
            Self::Leaf(points) => Box::new(points.iter().map(|point| Span::one(point.change))),
            Self::Inner(children) => Box::new(children.iter().map(|child| child.span)),
        };
        let first = spans.next()?;
        spans.try_fold(first, Span::then)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Framing::new(&[]);
        match self {
            Self::Leaf(points) => {
                bytes.tag(0);
                for point in points {
                    stored::Point { at: point.at.0, change: point.change as u128 }.commit(&mut bytes);
                }
            }
            Self::Inner(children) => {
                bytes.tag(1);
                for Child { place, span } in children {
                    stored::Child {
                        depth: [place.depth], first: place.first.0,
                        points: span.points, net: span.net as u128, high: span.high as u128,
                    }.commit(&mut bytes);
                }
            }
        }
        bytes.into_bytes()
    }

    /// The node stored at `place`, `None` for bytes no tree writes there.
    pub fn decode(place: Place, bytes: &[u8]) -> Option<Self> {
        let (tag, body) = bytes.split_first()?;
        let node = match tag {
            0 => {
                let (rows, rest) = body.as_chunks::<24>();
                if rows.is_empty() || !rest.is_empty() { return None; }
                Self::Leaf(rows.iter().map(|row| {
                    let stored::Point { at, change } = read_image(row).ok()?;
                    Some(Point { at: At(at), change: change as i128 })
                }).collect::<Option<_>>()?)
            }
            1 => {
                let (rows, rest) = body.as_chunks::<49>();
                if rows.is_empty() || !rest.is_empty() { return None; }
                Self::Inner(rows.iter().map(|row| {
                    let stored::Child { depth: [depth], first, points, net, high } = read_image(row).ok()?;
                    Some(Child {
                        place: Place::stored(depth, At(first))?,
                        span: Span { points, net: net as i128, high: high as i128 },
                    })
                }).collect::<Option<_>>()?)
            }
            _ => return None,
        };
        node.fits(place).then_some(node)
    }

    /// Whether the canonical tree can hold this node at `place`.
    fn fits(&self, place: Place) -> bool {
        match self {
            Self::Leaf(points) => points.len() <= LEAF && points.iter().all(|point| point.change != 0 && place.contains(point.at))
                && points.is_sorted_by(|earlier, later| earlier.at < later.at),
            Self::Inner(children) => place.depth < DEPTHS && (children.len() > 1 || place == Place::ROOT)
                && self.span().is_some_and(|span| span.points > LEAF as u64)
                && children.iter().all(|child| {
                    let leaf = child.span.points <= LEAF as u64;
                    child.span.points > 0 && place.contains(child.place.first)
                        && if leaf { child.place.depth == place.depth + 1 } else { place.depth < child.place.depth && child.place.depth < DEPTHS }
                })
                && children.is_sorted_by(|earlier, later| earlier.place.first.digit(place.depth) < later.place.first.digit(place.depth)),
        }
    }
}

/// Why the timeline could not be read or moved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Nodes to read before the change can be judged.
    Unread(BTreeSet<Place>),
    /// A stored node contradicts the tree, or a sum passes its type.
    Invalid,
}

/// A timeline as one decision reads and moves it. `read` answers `None` for a node not read yet and `Some(None)` for a known absence.
pub struct Timeline<R> {
    read: R,
    stored: BTreeMap<Place, Option<Node>>,
    nodes: BTreeMap<Place, Option<Node>>,
}

impl<R: Fn(Place) -> Result<Option<Option<Node>>, Fault>> Timeline<R> {
    pub fn new(read: R) -> Self { Self { read, stored: BTreeMap::new(), nodes: BTreeMap::new() } }

    fn node(&mut self, place: Place) -> Result<Option<Node>, Fault> {
        if let Some(node) = self.nodes.get(&place) { return Ok(node.clone()); }
        let node = (self.read)(place)?.ok_or_else(|| Fault::Unread([place].into()))?;
        self.stored.insert(place, node.clone());
        self.nodes.insert(place, node.clone());
        Ok(node)
    }

    /// The node a parent lists, which must be the one its span describes.
    fn child(&mut self, child: Child) -> Result<Node, Fault> {
        self.node(child.place)?.filter(|node| node.span() == Some(child.span)).ok_or(Fault::Invalid)
    }

    /// Reads the path to each of `ends`. Every path advances as far as it can before the unread nodes are asked for together.
    pub fn open(&mut self, ends: impl IntoIterator<Item = At>) -> Result<(), Fault> {
        let mut unread = BTreeSet::new();
        for at in ends {
            let mut place = Place::ROOT;
            loop {
                match self.node(place) {
                    Ok(Some(Node::Inner(children))) => {
                        let Some(child) = children.iter().find(|child| child.place.contains(at)) else { break };
                        place = child.place;
                    }
                    Ok(_) => break,
                    Err(Fault::Unread(more)) => { unread.extend(more); break; }
                    Err(fault) => return Err(fault),
                }
            }
        }
        if unread.is_empty() { Ok(()) } else { Err(Fault::Unread(unread)) }
    }

    /// The greatest quantity at an instant of `[from, to)`.
    pub fn highest(&mut self, from: At, to: Option<At>) -> Result<i128, Fault> {
        let mut scan = Scan { from, to, level: 0, high: None };
        if let Some(root) = self.node(Place::ROOT)? { self.scan(&root, &mut scan)?; }
        Ok(scan.high.unwrap_or(scan.level))
    }

    fn scan(&mut self, node: &Node, scan: &mut Scan) -> Result<(), Fault> {
        match node {
            Node::Leaf(points) => for point in points {
                if !scan.take(point.at, point.at, Span::one(point.change))? { break; }
            },
            Node::Inner(children) => for child in children {
                if scan.take(child.place.first, child.place.last(), child.span)? { continue; }
                if scan.ends_before(child.place.first) { break; }
                let node = self.child(*child)?;
                self.scan(&node, scan)?;
            },
        }
        Ok(())
    }

    /// Moves the quantity by `change` from `at` onward.
    pub fn shift(&mut self, at: At, change: i128) -> Result<(), Fault> {
        if change == 0 { return Ok(()); }
        let point = Point { at, change };
        let root = match self.node(Place::ROOT)? {
            None => Some(Node::Leaf(vec![point])),
            Some(Node::Leaf(mut points)) => {
                merge(&mut points, point)?;
                match points.len() {
                    0 => None,
                    len if len <= LEAF => Some(Node::Leaf(points)),
                    _ => Some(Node::Inner(self.children(0, points)?)),
                }
            }
            Some(Node::Inner(mut children)) => {
                self.shift_child(Place::ROOT, &mut children, point)?;
                Some(match self.gather(&children)? {
                    Some(points) => Node::Leaf(points),
                    None => Node::Inner(children),
                })
            }
        };
        self.nodes.insert(Place::ROOT, root);
        Ok(())
    }

    fn shift_child(&mut self, place: Place, children: &mut Vec<Child>, point: Point) -> Result<(), Fault> {
        let digit = |at: At| at.digit(place.depth);
        let i = children.partition_point(|child| digit(child.place.first) < digit(point.at));
        let held = children.get(i).copied().filter(|child| digit(child.place.first) == digit(point.at));
        let after = match held {
            None => Some(self.store(Place::of(place.depth + 1, point.at), Node::Leaf(vec![point]))?),
            Some(child) => self.shift_in(place.depth + 1, child, point)?,
        };
        if held.is_some() { children.remove(i); }
        if let Some(after) = after { children.insert(i, after); }
        Ok(())
    }

    /// Adds `point` to the subtree `child` of a parent whose children start at `depth`, and returns what the parent lists after.
    fn shift_in(&mut self, depth: u8, child: Child, point: Point) -> Result<Option<Child>, Fault> {
        if !child.place.contains(point.at) {
            // The digits the subtree skips no longer agree.
            let place = Place::meet(child.place.first, point.at);
            let added = self.store(Place::of(place.depth + 1, point.at), Node::Leaf(vec![point]))?;
            let mut children = vec![child, added];
            children.sort_by_key(|child| child.place.first);
            return self.store(place, Node::Inner(children)).map(Some);
        }
        let node = self.child(child)?;
        self.nodes.insert(child.place, None);
        match node {
            Node::Leaf(mut points) => {
                merge(&mut points, point)?;
                if points.is_empty() { return Ok(None); }
                self.build(depth, points).map(Some)
            }
            Node::Inner(mut children) => {
                self.shift_child(child.place, &mut children, point)?;
                if let Some(points) = self.gather(&children)? {
                    return self.build(depth, points).map(Some);
                }
                match children.as_slice() {
                    [only] => Ok(Some(*only)),
                    _ => self.store(child.place, Node::Inner(children)).map(Some),
                }
            }
        }
    }

    /// The points of `children`, whose nodes it removes, once one leaf can hold them all.
    fn gather(&mut self, children: &[Child]) -> Result<Option<Vec<Point>>, Fault> {
        let held = children.iter().try_fold(0u64, |held, child| held.checked_add(child.span.points)).ok_or(Fault::Invalid)?;
        if held > LEAF as u64 { return Ok(None); }
        let (mut points, mut unread) = (Vec::new(), BTreeSet::new());
        for child in children {
            match self.child(*child) {
                Ok(Node::Leaf(leaf)) => points.extend(leaf),
                Ok(Node::Inner(_)) => return Err(Fault::Invalid),
                Err(Fault::Unread(more)) => unread.extend(more),
                Err(fault) => return Err(fault),
            }
        }
        if !unread.is_empty() { return Err(Fault::Unread(unread)); }
        for child in children { self.nodes.insert(child.place, None); }
        Ok(Some(points))
    }

    /// The canonical subtree of `points`, which agree in every digit before `depth`.
    fn build(&mut self, depth: u8, points: Vec<Point>) -> Result<Child, Fault> {
        let (Some(first), Some(last)) = (points.first(), points.last()) else { return Err(Fault::Invalid) };
        if points.len() <= LEAF {
            let place = Place::of(depth, first.at);
            return self.store(place, Node::Leaf(points));
        }
        let place = Place::meet(first.at, last.at);
        let children = self.children(place.depth, points)?;
        self.store(place, Node::Inner(children))
    }

    fn children(&mut self, depth: u8, points: Vec<Point>) -> Result<Vec<Child>, Fault> {
        points.chunk_by(|a, b| a.at.digit(depth) == b.at.digit(depth)).map(|run| self.build(depth + 1, run.to_vec())).collect()
    }

    fn store(&mut self, place: Place, node: Node) -> Result<Child, Fault> {
        let span = node.span().ok_or(Fault::Invalid)?;
        self.nodes.insert(place, Some(node));
        Ok(Child { place, span })
    }

    /// The nodes the moves changed: each with its content, or `None` where it is gone.
    pub fn moved(&self) -> impl Iterator<Item = (Place, Option<&Node>)> {
        self.nodes.iter().filter(move |(place, node)| self.stored.get(*place).unwrap_or(&None) != *node).map(|(place, node)| (*place, node.as_ref()))
    }
}

struct Scan {
    from: At,
    to: Option<At>,
    /// The quantity after the points passed so far.
    level: i128,
    /// The greatest quantity in the range so far, once a point past its start is reached.
    high: Option<i128>,
}

impl Scan {
    fn ends_before(&self, at: At) -> bool { self.to.is_some_and(|to| to <= at) }

    /// Passes the points of one span within `[first, last]` if they all lie on one side of the range's start and before its end.
    fn take(&mut self, first: At, last: At, span: Span) -> Result<bool, Fault> {
        if last > self.from {
            if first <= self.from || self.ends_before(last) { return Ok(false); }
            let peak = self.level.checked_add(span.high).ok_or(Fault::Invalid)?;
            self.high = Some(self.high.unwrap_or(self.level).max(peak));
        }
        self.level = self.level.checked_add(span.net).ok_or(Fault::Invalid)?;
        Ok(true)
    }
}

fn merge(points: &mut Vec<Point>, point: Point) -> Result<(), Fault> {
    match points.binary_search_by_key(&point.at, |held| held.at) {
        Ok(i) => {
            let held = points.get_mut(i).ok_or(Fault::Invalid)?;
            held.change = held.change.checked_add(point.change).ok_or(Fault::Invalid)?;
            if held.change == 0 { points.remove(i); }
        }
        Err(i) => points.insert(i, point),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    type Stored = BTreeMap<Place, Node>;

    fn over(stored: &Stored) -> Timeline<impl Fn(Place) -> Result<Option<Option<Node>>, Fault> + '_> {
        Timeline::new(|place| Ok(Some(stored.get(&place).cloned())))
    }

    /// `stored` after `shifts`, each node encoded and read back.
    fn shifted(stored: &Stored, shifts: &[(i64, i128)]) -> Stored {
        let mut timeline = over(stored);
        for (at, change) in shifts { timeline.shift(At::new(*at), *change).unwrap(); }
        let mut after = stored.clone();
        for (place, node) in timeline.moved() {
            match node {
                Some(node) => { after.insert(place, Node::decode(place, &node.encode()).expect("a canonical node")); }
                None => { after.remove(&place); }
            }
        }
        after
    }

    /// A reproducible spread of instants: dense runs, day steps, and both ends of time.
    fn instants(count: u64) -> Vec<i64> {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        (0..count).map(|i| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            match i % 4 {
                0 => 1_790_000_000_000_000 + (state % 400) as i64,
                1 => 1_790_000_000_000_000 + (state % 900) as i64 * 86_400_000_000,
                2 => state as i64,
                _ => if state & 1 == 0 { i64::MIN + (state >> 1) as i64 % 3 } else { i64::MAX - (state >> 1) as i64 % 3 },
            }
        }).collect()
    }

    #[test]
    fn a_node_has_one_form_and_every_other_is_refused() {
        let leaf = Node::Leaf(vec![Point { at: At(3), change: -2 }]);
        let bytes = leaf.encode();
        assert_eq!(bytes, [&[0][..], &3_u64.to_be_bytes(), &(-2_i128).to_be_bytes()].concat());
        assert_eq!(Node::decode(Place::ROOT, &bytes), Some(leaf));
        let inner = Node::Inner(vec![Child {
            place: Place::of(1, At(5)), span: Span { points: LEAF as u64 + 1, net: -7, high: 9 },
        }]);
        let bytes = inner.encode();
        assert_eq!(bytes, [
            &[1, 1][..], &0_u64.to_be_bytes(), &65_u64.to_be_bytes(), &(-7_i128).to_be_bytes(), &9_i128.to_be_bytes(),
        ].concat());
        assert_eq!(Node::decode(Place::ROOT, &bytes), Some(inner));
        for end in 0..bytes.len() { assert_eq!(Node::decode(Place::ROOT, &bytes[..end]), None, "{end}"); }
        assert_eq!(Node::decode(Place::ROOT, &[&bytes[..], &[0]].concat()), None);
    }

    #[test]
    fn instants_keep_their_order_and_their_digits_name_nested_ranges() {
        let ends = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
        assert!(ends.windows(2).all(|pair| At::new(pair[0]) < At::new(pair[1])));
        for at in ends {
            for depth in 0..=DEPTHS {
                let place = Place::of(depth, At::new(at));
                assert!(place.contains(At::new(at)) && Place::stored(depth, place.first) == Some(place));
                assert!(depth == 0 || Place::of(depth - 1, At::new(at)).contains(place.last()));
            }
        }
        assert_eq!(Place::of(DEPTHS, At::new(7)).last(), At::new(7), "the last depth names one instant");
        for (a, b) in [(0, 1), (0, 63), (0, 64), (-1, 0), (i64::MIN, i64::MAX), (1 << 53, 1 << 54)] {
            let (a, b) = (At::new(a), At::new(b));
            let place = Place::meet(a, b);
            assert!(place.contains(b) && a.digit(place.depth) != b.digit(place.depth));
        }
    }

    #[test]
    fn the_tree_is_the_sum_of_its_steps_whatever_order_wrote_them() {
        let at = instants(900);
        let steps: Vec<(i64, i128)> = at.iter().enumerate().map(|(i, at)| (*at, if i % 3 == 0 { -2 } else { 1 + i as i128 % 5 })).collect();
        let forward = steps.chunks(7).fold(Stored::new(), |stored, chunk| shifted(&stored, chunk));
        let backward: Vec<_> = steps.iter().rev().copied().collect();
        assert_eq!(shifted(&Stored::new(), &backward), forward, "one shape");
        let sum = |t: i64| steps.iter().filter(|(at, _)| *at <= t).map(|(_, change)| change).sum::<i128>();
        for pair in at.windows(2) {
            let (from, to) = (pair[0].min(pair[1]), pair[0].max(pair[1]));
            let within = |t: &&i64| from < **t && **t < to;
            let expected = at.iter().filter(within).map(|t| sum(*t)).chain([sum(from)]).max().unwrap();
            let mut timeline = over(&forward);
            assert_eq!(timeline.highest(At::new(from), (from < to).then(|| At::new(to))).unwrap(),
                if from < to { expected } else { at.iter().filter(|t| **t > from).map(|t| sum(*t)).chain([sum(from)]).max().unwrap() });
            assert!(timeline.nodes.len() <= 2 * usize::from(DEPTHS), "a range reads two paths");
        }
        let undo: Vec<_> = steps.iter().map(|(at, change)| (*at, -change)).collect();
        assert_eq!(undo.chunks(5).fold(forward, |stored, chunk| shifted(&stored, chunk)), Stored::new(), "an empty timeline has no node");
    }

    #[test]
    fn a_leaf_splits_past_its_size_and_the_children_merge_back() {
        let full = shifted(&Stored::new(), &(0..LEAF as i64).map(|at| (at * 1000, 1)).collect::<Vec<_>>());
        assert_eq!(full.len(), 1);
        let split = shifted(&full, &[(i64::MAX, 1)]);
        assert!(split.len() > 2 && matches!(split[&Place::ROOT], Node::Inner(_)));
        assert_eq!(shifted(&split, &[(i64::MAX, -1)]), full);
    }

    #[test]
    fn every_unread_path_is_asked_for_together_and_a_contradicting_child_is_refused() {
        let stored = shifted(&Stored::new(), &instants(600).into_iter().map(|at| (at, 1)).collect::<Vec<_>>());
        let mut blind = Timeline::new(|_| Ok(None));
        assert_eq!(blind.open([At::new(0), At::new(9)]), Err(Fault::Unread([Place::ROOT].into())));
        let mut rooted = Timeline::new(|place| Ok((place == Place::ROOT).then(|| stored.get(&place).cloned())));
        let Err(Fault::Unread(next)) = rooted.open([At::new(i64::MIN), At::new(i64::MAX)]) else { panic!("two paths to read") };
        assert_eq!(next.len(), 2);
        let mut torn = stored.clone();
        let place = *torn.keys().last().unwrap();
        torn.remove(&place);
        assert_eq!(over(&torn).shift(place.first, 1), Err(Fault::Invalid));
    }

    #[test]
    fn bytes_no_tree_writes_do_not_decode() {
        let point = |at, change| Point { at: At::new(at), change };
        for node in [
            Node::Leaf(Vec::new()), Node::Leaf(vec![point(1, 0)]), Node::Leaf(vec![point(2, 1), point(1, 1)]),
            Node::Leaf((0..=LEAF as i64).map(|at| point(at, 1)).collect()), Node::Inner(Vec::new()),
            Node::Inner(vec![Child { place: Place::of(1, At::new(0)), span: Span::one(1) }]),
        ] {
            assert_eq!(Node::decode(Place::ROOT, &node.encode()), None, "{node:?}");
        }
        assert_eq!(Node::decode(Place::ROOT, &[2]), None);
        assert_eq!(Node::decode(Place::ROOT, &[]), None);
    }
}
