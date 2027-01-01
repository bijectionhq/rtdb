//! What a member's retained roots prove about everything else it stores.
//!
//! An erase waits for a member until nothing the member stores can hold what it covers. Its retained roots answer for
//! what they reach. This decides the two bounds under which the rest is judged: the version an upload must have been
//! taken at or past, and the position a retirement must lie past. Both are only as good as the weakest root, so one root
//! that does not reflect the erase leaves no bounds at all.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The turn reading is absent until the image opens and reflects the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !(turn matches Some(held) && !held),
))]
// lean-link: erase_review = RTDB.Erase.Review.RootNeedsWriter
pub(super) fn needs_writer(turn: Option<bool>) -> bool {
    match turn { Some(held) => held, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WriterHold {
    Released,
    Local,
    Inherited,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Released <==> (turn matches Some(held) && !held),
        out is Local <==> (own && !(turn matches Some(held) && !held)),
        out is Inherited <==> (!own && !(turn matches Some(held) && !held)),
))]
pub(super) fn writer_hold(own: bool, turn: Option<bool>) -> WriterHold {
    if !needs_writer(turn) { WriterHold::Released }
    else if own { WriterHold::Local }
    else { WriterHold::Inherited }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MemberHold {
    Newest,
    Registered,
    Neither,
}

/// A registration alone can lapse, but the newest root needs a successor even when also registered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Newest <==> newest,
        out is Registered <==> (!newest && registered),
        out is Neither <==> (!newest && !registered),
))]
pub(super) fn member_hold(newest: bool, registered: bool) -> MemberHold {
    if newest { MemberHold::Newest } else if registered { MemberHold::Registered } else { MemberHold::Neither }
}

/// One retained root: whether the member published it itself, the position it covers, and the version from which its image
/// holds nothing the erase covers ([`super::frame_bound::reflected`]), or `None` where the image still holds something.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Root {
    pub(super) own: bool,
    pub(super) through: u64,
    pub(super) clean_from: Option<u64>,
}

/// Whether a retirement at `at` lies past `oldest`, the oldest root the member published itself and still keeps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match oldest { Some(first) => first < at, None => false }),
))]
// lean-link: erase_review = RTDB.Erase.Images.Accepts
fn retired_after(oldest: Option<u64>, at: u64) -> bool {
    match oldest { Some(first) => first < at, None => false }
}

/// The bounds a member's retained roots give. Only [`Retained::of`] forms them.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Retained {
    reflected_at: u64,
    oldest: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Retained {
        pub(super) closed spec fn reflection(self) -> u64 { self.reflected_at }

        pub(super) closed spec fn first(self) -> Option<u64> { self.oldest }

        pub(super) open spec fn limit(self) -> u64 {
            match self.first() { Some(at) => at, None => u64::MAX }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Retained {
    /// The bounds of `roots`, or `None` where one does not reflect the erase. A member that retains no root proves none
    /// of its uploads, so its bounds are the greatest position.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (forall|i: int| 0 <= i < roots@.len() ==> (#[trigger] roots@[i]).clean_from.is_some()),
            out matches Some(kept) ==> {
                &&& forall|i: int| 0 <= i < roots@.len() ==> (#[trigger] roots@[i]).clean_from->0 <= kept.reflection()
                &&& forall|i: int| 0 <= i < roots@.len() && (#[trigger] roots@[i]).own ==> kept.limit() <= roots@[i].through
                &&& kept.first() matches Some(at) ==> exists|i: int|
                    0 <= i < roots@.len() && (#[trigger] roots@[i]).own && roots@[i].through == at
                &&& roots@.len() == 0 ==> kept.reflection() == u64::MAX
            },
    ))]
    pub(super) fn of(roots: &[Root]) -> Option<Self> {
        let mut kept = Self { reflected_at: if roots.is_empty() { u64::MAX } else { 0 }, oldest: None };
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= roots@.len(),
                roots@.len() == 0 ==> kept.reflected_at == u64::MAX,
                forall|j: int| 0 <= j < i ==> (#[trigger] roots@[j]).clean_from.is_some()
                    && roots@[j].clean_from->0 <= kept.reflected_at,
                forall|j: int| 0 <= j < i && (#[trigger] roots@[j]).own ==> kept.limit() <= roots@[j].through,
                kept.oldest matches Some(at) ==> exists|j: int|
                    0 <= j < i && (#[trigger] roots@[j]).own && roots@[j].through == at,
            decreases roots@.len() - i,
        ))]
        while i < roots.len() {
            let root = roots[i];
            let Some(from) = root.clean_from else { return None };
            if kept.reflected_at < from { kept.reflected_at = from; }
            if root.own {
                kept.oldest = match kept.oldest {
                    Some(at) if at <= root.through => Some(at),
                    _ => Some(root.through),
                };
            }
            i += 1;
        }
        Some(kept)
    }

    /// The version from which an upload of the member holds nothing the erase covers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.reflection()))]
    pub(super) fn reflected_at(&self) -> u64 { self.reflected_at }

    /// The oldest root the member published itself and still keeps.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.first()))]
    pub(super) fn oldest(&self) -> Option<u64> { self.oldest }

    /// The position a retirement must lie past to have retired objects of a retained root or a later one only.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.limit()))]
    pub(super) fn bound(&self) -> u64 {
        match self.oldest { Some(at) => at, None => u64::MAX }
    }

    /// Whether the retirement recorded at `at` took its objects from a root the bounds cover.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.limit() < at)))]
    pub(super) fn follows(&self, at: u64) -> bool { retired_after(self.oldest, at) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(own: bool, through: u64, clean_from: Option<u64>) -> Root { Root { own, through, clean_from } }

    #[test]
    fn one_root_from_before_the_erase_leaves_no_bounds() {
        assert_eq!(Retained::of(&[root(true, 9, Some(5)), root(true, 3, None)]), None);
    }

    #[test]
    fn the_latest_reflection_and_the_oldest_own_root_bound_the_rest() {
        let kept = Retained::of(&[root(true, 9, Some(5)), root(false, 2, Some(7)), root(true, 6, Some(5))]).unwrap();
        assert_eq!((kept.reflected_at(), kept.oldest()), (7, Some(6)), "an inherited root bounds no retirement of the member");
        assert!(!kept.follows(6) && kept.follows(7));
        let ended = Retained::of(&[]).unwrap();
        assert_eq!((ended.reflected_at(), ended.oldest()), (u64::MAX, None));
        assert!(!ended.follows(u64::MAX));
    }
}
