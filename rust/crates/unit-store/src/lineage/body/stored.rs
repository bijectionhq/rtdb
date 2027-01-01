//! The stored form of a lineage manifest, behind its format.
//!
//! A manifest has one form. It names the write that made it, and its fork edges stand in the order of their children, each
//! child once. Whatever breaks that is neither written nor read. `verification/verus/lineage_body` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::{CanonicalCodec, image, read_image};
#[cfg(verus_keep_ghost)]
use {rtdb_value::codec::{Image, Pair, image_exact, image_spec}, vstd::prelude::*};

/// One database's manifest, as one write left it.
#[derive(CanonicalCodec)]
pub struct Body {
    /// The id of the write, never zero. Two writes of one lineage have different bytes.
    pub write: u128,
    pub born_of: Origin,
    pub edges: Vec<Edge>,
    pub live_children: u64,
    pub child_edit: Pending,
    pub unlinked: bool,
    pub unlink_refused: Refused,
    pub closed: bool,
    pub birth: Fate,
}

#[derive(CanonicalCodec)]
pub enum Origin {
    None,
    Of(Parent),
}

#[derive(CanonicalCodec)]
pub struct Parent {
    pub database: u128,
    pub birth: Birth,
    pub source_through: u64,
    /// In microseconds, like every time here.
    pub t_birth_hi: Time,
    pub source: Inherits,
    pub borrowed: Borrowed,
}

#[derive(CanonicalCodec)]
pub enum Time {
    None,
    At(i64),
}

#[derive(CanonicalCodec)]
pub enum Birth {
    Fork { at: u64, as_of: Time },
    BitemporalFork { at: u64, as_of: Time, valid_time: i64 },
    DeclaredLoss,
}

#[derive(CanonicalCodec)]
pub enum Inherits {
    Unstated,
    Nothing,
    Root(NamedRoot),
}

#[derive(CanonicalCodec)]
pub enum Borrowed {
    None,
    Root(NamedRoot),
}

#[derive(CanonicalCodec)]
pub struct NamedRoot {
    pub owner: u128,
    pub at: u64,
    pub digest: [u8; 32],
}

/// The edge to one child, with the attempt that owns it.
#[derive(CanonicalCodec)]
pub struct Edge {
    pub child: u128,
    pub opened: i64,
    pub newest: Newest,
    pub roots: Vec<Root>,
    pub attempt: u128,
    pub expires_at: i64,
    pub loss: bool,
}

#[derive(CanonicalCodec)]
pub enum Newest {
    None,
    Root(Root),
}

/// A root of the parent: its position and the digest of its top page.
#[derive(CanonicalCodec)]
pub struct Root {
    pub at: u64,
    pub digest: [u8; 32],
}

/// The link or unlink that was started and not finished.
#[derive(CanonicalCodec)]
pub enum Pending {
    None,
    Link { id: u128, child: u128, parent: Parent },
    Unlink { id: u128, child: u128 },
}

#[derive(CanonicalCodec)]
pub enum Refused {
    None,
    By(u128),
}

#[derive(CanonicalCodec)]
pub enum Fate {
    Open,
    Borne,
    Never,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Every child stands behind the ones with a smaller id, and once.
pub open spec fn ascending(edges: Seq<Edge>) -> bool {
    forall|i: int, j: int| 0 <= i < j < edges.len() ==> (#[trigger] edges[i]).child < (#[trigger] edges[j]).child
}

impl Body {
    pub open spec fn whole(self) -> bool { self.write != 0 && ascending(self.edges@) }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Body {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.whole()))]
    fn is_whole(&self) -> bool {
        if self.write == 0 { return false; }
        let mut next = 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                1 <= next, self.write != 0,
                forall|i: int, j: int| 0 <= i < j < next && j < self.edges@.len()
                    ==> (#[trigger] self.edges@[i]).child < (#[trigger] self.edges@[j]).child,
            decreases self.edges@.len() - next,
        ))]
        while next < self.edges.len() {
            if self.edges[next - 1].child >= self.edges[next].child {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(!(self.edges@[next - 1].child < self.edges@[next as int].child));
                    assert(!ascending(self.edges@));
                }
                return false;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int, j: int| 0 <= i < j < next + 1 && j < self.edges@.len()
                    implies (#[trigger] self.edges@[i]).child < (#[trigger] self.edges@[j]).child by {
                    if j == next && i < next - 1 {
                        assert(self.edges@[i].child < self.edges@[next - 1].child);
                    }
                }
            }
            next += 1;
        }
        true
    }

    /// The bytes of a manifest that [`Body::read`] takes, or none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == self.whole(),
        out matches Some(bytes) ==> self.fits() && bytes@ == image_spec(self),
    ))]
    pub fn written(&self) -> Option<Vec<u8>> {
        if !self.is_whole() { return None; }
        Some(image(self))
    }

    /// The one whole manifest with these bytes. `None` says that no such manifest was ever written.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(body) ==> body.whole() && body.fits() && bytes@ == image_spec(&body),
        out is None ==> forall|body: Body| body.whole() && body.fits() ==> #[trigger] image_spec(&body) != bytes@,
    ))]
    pub fn read(bytes: &[u8]) -> Option<Self> {
        let body = match read_image::<Self>(bytes) {
            Ok(body) => body,
            Err(_) => return None,
        };
        if !body.is_whole() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: Body| other.whole() && other.fits() implies #[trigger] image_spec(&other) != bytes@ by {
                    if image_spec(&other) == bytes@ {
                        image_exact(&other, &body);
                        same_edges(other, body);
                    }
                }
            }
            return None;
        }
        Some(body)
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Two manifests with the same fields are whole together.
pub proof fn same_edges(one: Body, other: Body)
    requires one.same(&other),
    ensures one.whole() == other.whole(),
{
    same_fields(one, other);
    assert forall|i: int, j: int| 0 <= i < j < one.edges@.len() implies
        ((#[trigger] one.edges@[i]).child < (#[trigger] one.edges@[j]).child) == (other.edges@[i].child < other.edges@[j].child) by {}
    if ascending(one.edges@) {
        assert forall|i: int, j: int| 0 <= i < j < other.edges@.len() implies
            (#[trigger] other.edges@[i]).child < (#[trigger] other.edges@[j]).child by {
            assert(one.edges@[i].child < one.edges@[j].child);
        }
    }
    if ascending(other.edges@) {
        assert forall|i: int, j: int| 0 <= i < j < one.edges@.len() implies
            (#[trigger] one.edges@[i]).child < (#[trigger] one.edges@[j]).child by {
            assert(other.edges@[i].child < other.edges@[j].child);
        }
    }
}

/// What the packed fields of two equal manifests say of the write and of each edge's child.
proof fn same_fields(one: Body, other: Body)
    requires one.same(&other),
    ensures
        one.write == other.write, one.edges@.len() == other.edges@.len(),
        forall|i: int| 0 <= i < one.edges@.len() ==> (#[trigger] one.edges@[i]).child == other.edges@[i].child,
{
    reveal(Body::__codec_pack);
    reveal(Pair::__same);
    assert(one.edges.same(&other.edges));
    assert forall|i: int| 0 <= i < one.edges@.len() implies (#[trigger] one.edges@[i]).child == other.edges@[i].child by {
        reveal(Edge::__codec_pack);
        assert(one.edges@[i].same(&other.edges@[i]));
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match field { Some(value) => Newest::Root(value), None => Newest::None },
))]
pub(crate) fn newest(field: Option<Root>) -> Newest {
    match field {
        Some(value) => Newest::Root(value),
        None => Newest::None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match field { Newest::Root(value) => Some(value), Newest::None => None },
))]
pub(crate) fn newest_of(field: Newest) -> Option<Root> {
    match field {
        Newest::Root(value) => Some(value),
        Newest::None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match field { Some(value) => Origin::Of(value), None => Origin::None },
))]
pub(crate) fn origin(field: Option<Parent>) -> Origin {
    match field {
        Some(value) => Origin::Of(value),
        None => Origin::None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match field { Origin::Of(value) => Some(value), Origin::None => None },
))]
pub(crate) fn origin_of(field: Origin) -> Option<Parent> {
    match field {
        Origin::Of(value) => Some(value),
        Origin::None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match field { Some(value) => Refused::By(value), None => Refused::None },
))]
pub(crate) fn refusal(field: Option<u128>) -> Refused {
    match field {
        Some(value) => Refused::By(value),
        None => Refused::None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match field { Refused::By(value) => Some(value), Refused::None => None },
))]
pub(crate) fn refusal_of(field: Refused) -> Option<u128> {
    match field {
        Refused::By(value) => Some(value),
        Refused::None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match field { Some(value) => Borrowed::Root(value), None => Borrowed::None },
))]
pub(crate) fn borrowed(field: Option<NamedRoot>) -> Borrowed {
    match field {
        Some(value) => Borrowed::Root(value),
        None => Borrowed::None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match field { Borrowed::Root(value) => Some(value), Borrowed::None => None },
))]
pub(crate) fn borrowed_of(field: Borrowed) -> Option<NamedRoot> {
    match field {
        Borrowed::Root(value) => Some(value),
        Borrowed::None => None,
    }
}
