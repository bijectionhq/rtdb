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

#[allow(clippy::indexing_slicing, clippy::arithmetic_side_effects, reason = "Verus proves every index in bounds and every sum in range.")]
mod place;
#[allow(clippy::indexing_slicing, clippy::arithmetic_side_effects, reason = "Verus proves every index in bounds and every sum in range.")]
mod scan;
pub(crate) mod span;
mod stored;
#[allow(clippy::indexing_slicing, clippy::arithmetic_side_effects, reason = "Verus proves every index in bounds and every sum in range.")]
mod tree;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::{codec::{Committed, read_image}, framing::Framing, index_key::signed_order};
pub use place::{DEPTHS, Place};
pub use scan::{At, Point};
use span::Span;
pub use tree::{Child, Fault, LEAF, Node, Timeline};

impl At {
    pub fn new(micros: i64) -> Self { Self(signed_order(micros)) }

    /// The order flips one bit, so it is its own inverse.
    pub fn micros(self) -> i64 { signed_order(self.0 as i64) as i64 }
}

impl Place {
    /// The bytes that follow a group's identity in the node's key, in time order at each depth.
    pub fn to_bytes(self) -> [u8; 9] {
        let mut bytes = [self.depth; 9];
        bytes[1..].copy_from_slice(&self.first.0.to_be_bytes());
        bytes
    }
}

impl Node {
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
}

impl<R: Fn(Place) -> Result<Option<Option<Node>>, Fault>> Timeline<R> {
    pub fn new(read: R) -> Self { Self { read, stored: BTreeMap::new(), nodes: BTreeMap::new() } }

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
        if unread.is_empty() { Ok(()) } else { Err(Fault::Unread(unread.into_iter().collect())) }
    }

    /// The nodes the moves changed: each with its content, or `None` where it is gone.
    pub fn moved(&self) -> impl Iterator<Item = (Place, Option<&Node>)> {
        self.nodes.iter().filter(move |(key, node)| self.stored.get(*key).unwrap_or(&None) != *node)
            .map(|(key, node)| (Place::from_key(*key), node.as_ref()))
    }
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
