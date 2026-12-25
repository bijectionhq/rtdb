//! The one storage order of a register. Covered roots ascend by position
//! and pending roots by position, then catalog. Neither order carries
//! information, so a register's fields determine its stored vectors.

#![allow(unexpected_cfgs)]

use super::register::{RegisteredRoot, RootRegister};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_value::big_endian as word;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::boundary::positioned;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::head_word as word;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

// Position and all four words of the catalog, without a second digest.
type Identity = (u64, u64, u64, u64, u64);

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
spec fn key(root: RegisteredRoot) -> Identity {
    let d = root.1@;
    (root.0, word::value(d), word::value(d.skip(8)), word::value(d.skip(16)), word::value(d.skip(24)))
}

proof fn reconstruct(root: RegisteredRoot)
    ensures
        key(root).0 == root.0,
        word::bytes(key(root).1) + word::bytes(key(root).2)
            + word::bytes(key(root).3) + word::bytes(key(root).4) == root.1@,
{
    let d = root.1@;
    word::bytes_value(d);
    word::bytes_value(d.skip(8));
    word::bytes_value(d.skip(16));
    word::bytes_value(d.skip(24));
    assert(d.take(8) + d.skip(8).take(8) + d.skip(16).take(8) + d.skip(24).take(8) =~= d);
}

proof fn identity(a: RegisteredRoot, b: RegisteredRoot)
    ensures (key(a) == key(b)) == (a == b),
{
    if key(a) == key(b) {
        reconstruct(a);
        reconstruct(b);
        assert(a.1 =~= b.1);
    }
}

pub(super) closed spec fn precedes(a: RegisteredRoot, b: RegisteredRoot) -> bool {
    let x = key(a);
    let y = key(b);
    x.0 < y.0 || (x.0 == y.0 && (x.1 < y.1 || (x.1 == y.1 && (x.2 < y.2 || (x.2 == y.2
        && (x.3 < y.3 || (x.3 == y.3 && x.4 < y.4)))))))
}

pub(super) open spec fn ascending(s: Seq<RegisteredRoot>) -> bool {
    forall|i: int, j: int| 0 <= i < j < s.len() ==> precedes(#[trigger] s[i], #[trigger] s[j])
}

pub(super) proof fn compared(a: RegisteredRoot, b: RegisteredRoot)
    ensures
        !(precedes(a, b) && precedes(b, a)),
        precedes(a, b) ==> a != b,
        !precedes(a, b) && !precedes(b, a) ==> a == b,
{
    identity(a, b);
}

pub(super) proof fn chained(a: RegisteredRoot, b: RegisteredRoot, c: RegisteredRoot)
    requires precedes(a, b), precedes(b, c),
    ensures precedes(a, c),
{}

// Two ascending lists of the same roots are the same list.
pub(super) proof fn same_members(a: Seq<RegisteredRoot>, b: Seq<RegisteredRoot>)
    requires
        ascending(a), ascending(b),
        forall|r: RegisteredRoot| #[trigger] a.contains(r) == #[trigger] b.contains(r),
    ensures a == b,
    decreases a.len(),
{
    if a.len() == 0 {
        if b.len() > 0 { assert(b.contains(b[0])); assert(a.contains(b[0])); }
        assert(a =~= b);
    } else {
        let n = a.len() - 1;
        assert(a.contains(a[n]));
        assert(b.contains(a[n]));
        let m = b.len() - 1;
        assert(b.contains(b[m]));
        assert(a.contains(b[m]));
        let i = choose|i: int| 0 <= i < a.len() && a[i] == b[m];
        let j = choose|j: int| 0 <= j < b.len() && b[j] == a[n];
        compared(a[n], b[m]);
        if i < n && j < m {
            assert(precedes(a[i], a[n]));
            assert(precedes(b[j], b[m]));
        }
        assert(a[n] == b[m]);
        let x = a.drop_last();
        let y = b.drop_last();
        assert(x.len() == n && y.len() == m);
        assert forall|r: RegisteredRoot| #[trigger] x.contains(r) == #[trigger] y.contains(r) by {
            if x.contains(r) {
                let k = x.index_of(r);
                assert(0 <= k < n && x[k] == r);
                assert(0 <= k < a.len() && a[k] == r);
                assert(a.contains(r));
                assert(b.contains(r));
                compared(a[k], a[n]);
                let l = b.index_of(r);
                assert(0 <= l < b.len() && b[l] == r);
                assert(l < m && y[l] == r);
                assert(y.contains(r));
            }
            if y.contains(r) {
                let k = y.index_of(r);
                assert(0 <= k < m && y[k] == r);
                assert(0 <= k < b.len() && b[k] == r);
                assert(b.contains(r));
                assert(a.contains(r));
                compared(b[k], b[m]);
                let l = a.index_of(r);
                assert(0 <= l < a.len() && a[l] == r);
                assert(l < n && x[l] == r);
                assert(x.contains(r));
            }
        }
        same_members(x, y);
        assert(a =~= x.push(a[n]));
        assert(b =~= y.push(b[m]));
    }
}

pub(super) proof fn placed(s: Seq<RegisteredRoot>, i: int, root: RegisteredRoot)
    requires
        ascending(s), 0 <= i <= s.len(),
        forall|k: int| 0 <= k < i ==> precedes(#[trigger] s[k], root),
        forall|k: int| i <= k < s.len() ==> precedes(root, #[trigger] s[k]),
    ensures
        ascending(s.insert(i, root)),
        forall|r: RegisteredRoot| #[trigger] s.insert(i, root).contains(r) == (s.contains(r) || r == root),
{
    let t = s.insert(i, root);
    assert forall|j: int, k: int| 0 <= j < k < t.len() implies precedes(#[trigger] t[j], #[trigger] t[k]) by {
        if j != i { assert(t[j] == s[if j < i { j } else { j - 1 }]); }
        if k != i { assert(t[k] == s[if k < i { k } else { k - 1 }]); }
    }
    assert forall|r: RegisteredRoot| #[trigger] t.contains(r) == (s.contains(r) || r == root) by {
        if s.contains(r) {
            let k = choose|k: int| 0 <= k < s.len() && s[k] == r;
            assert(t[if k < i { k } else { k + 1 }] == r);
        }
        if r == root { assert(t[i] == r); }
        if t.contains(r) && r != root {
            let k = choose|k: int| 0 <= k < t.len() && t[k] == r;
            assert(s[if k < i { k } else { k - 1 }] == r);
        }
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == key(root)))]
fn words(root: RegisteredRoot) -> Identity {
    let (a, rest) = word::split(&root.1).unwrap();
    let (b, rest) = word::split(rest).unwrap();
    let (c, rest) = word::split(rest).unwrap();
    let (d, _) = word::split(rest).unwrap();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(root.1@.skip(8).skip(8) =~= root.1@.skip(16));
        assert(root.1@.skip(16).skip(8) =~= root.1@.skip(24));
    }
    (root.0, a, b, c, d)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == precedes(a, b)))]
pub(super) fn before(a: RegisteredRoot, b: RegisteredRoot) -> bool {
    let x = words(a);
    let y = words(b);
    x.0 < y.0 || (x.0 == y.0 && (x.1 < y.1 || (x.1 == y.1 && (x.2 < y.2 || (x.2 == y.2
        && (x.3 < y.3 || (x.3 == y.3 && x.4 < y.4)))))))
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl RootRegister {
    /// Each stored root must follow its neighbour, so a repeated or
    /// competing entry refuses the register. No pending root is covered.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.consistent()))]
    pub(super) fn valid_entries(&self) -> bool {
        let mut i = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                i <= self.covered@.len(),
                forall|j: int| 0 <= j < i ==> #[trigger] self.covered@[j].admissible(),
                forall|j: int, k: int| 0 <= j < k < i ==>
                    #[trigger] self.covered@[j].root.0 < #[trigger] self.covered@[k].root.0,
            decreases self.covered@.len() - i,
        ))]
        while i < self.covered.len() {
            let record = self.covered[i];
            if !record.valid_entry() || (i > 0 && self.covered[i - 1].root.0 >= record.root.0) {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    if positioned(self.covered@) {
                        assert(self.covered@[i as int].admissible());
                        if i > 0 { assert(self.covered@[i - 1].root.0 < self.covered@[i as int].root.0); }
                    }
                }
                return false;
            }
            i += 1;
        }
        let mut j = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                j <= self.pending@.len(), positioned(self.covered@),
                forall|x: int, y: int| 0 <= x < y < j ==>
                    precedes(#[trigger] self.pending@[x], #[trigger] self.pending@[y]),
                forall|x: int, y: int| 0 <= x < j && 0 <= y < self.covered@.len() ==>
                    self.pending@[x] != self.covered@[y].root,
            decreases self.pending@.len() - j,
        ))]
        while j < self.pending.len() {
            let root = self.pending[j];
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            let mut inspected = verus_exec_expr! { Ghost(0nat) };
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { self.occurrence(root); }
            if (j > 0 && !before(self.pending[j - 1], root))
                || self.publication(root, #[cfg(all(verus_keep_ghost, not(feature = "verus")))] &mut inspected).is_some()
            {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    if ascending(self.pending@) && j > 0 {
                        assert(precedes(self.pending@[j - 1], self.pending@[j as int]));
                    }
                }
                return false;
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|x: int, y: int| 0 <= x < y < j + 1 implies
                    precedes(#[trigger] self.pending@[x], #[trigger] self.pending@[y]) by {
                    if y == j && x < j - 1 { chained(self.pending@[x], self.pending@[j - 1], root); }
                }
            }
            j += 1;
        }
        true
    }

    /// The register and write identity stored bytes carry: the writer's encoding of a consistent register, the only
    /// register a reader ever takes from a stored root register. Bytes that encode no register, or only an inconsistent
    /// one, read as nothing. `RTDB.System.Multi.NativeOpening.Projected` takes the store's register from this answer.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out matches Some((register, write)) ==> data@ == register.encoded(write) && register.consistent(),
        out is None ==> forall|register: RootRegister, write: [u8; 16]|
            #[trigger] register.encoded(write) == data@ ==> !register.consistent(),
    ))]
    pub(super) fn stored(data: &[u8]) -> Option<(Self, [u8; 16])> {
        let (register, write) = Self::from_bytes(data)?;
        if !register.valid_entries() {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|other: RootRegister, peer: [u8; 16]|
                    #[trigger] other.encoded(peer) == data@ implies !other.consistent() by {
                    register.injective(&other, write, peer);
                    assert(register.covered@ == other.covered@ && register.pending@ == other.pending@);
                }
            }
            return None;
        }
        Some((register, write))
    }
}
