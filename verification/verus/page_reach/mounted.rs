//! Catalog reservations through the storage root and the
//! permanent admission directory. The caller supplies the same root
//! on publication and listing. The encoder supplies the exact text.

use crate::{
    address, fixed, key_path, path::{self, ObjectKey}, permanent, readback, register, routing, FamilySpace,
};
use vstd::{prelude::*, utf8};

verus! {
fn under(dir: &ObjectKey, page: &ObjectKey) -> (out: Option<ObjectKey>)
    ensures
        out.is_some() == (dir.raw().len() + 1 + page.raw().len() <= isize::MAX),
        out matches Some(key) ==> key.raw() == dir.raw().push(47u8) + page.raw(),
{
    let key = dir.joined(page, |_| String::new())?;
    let _ = page.as_str();
    proof {
        let start = dir.raw().len() as int;
        assert(key.raw()[start] == 47);
        assert(key.raw().take(start) =~= dir.raw());
        assert(key.raw().skip(start + 1) =~= page.raw());
    }
    let inside = key.is_under(dir);
    assert(inside);
    let decoded = key.strip_prefix(dir).unwrap();
    assert(decoded.raw() =~= page.raw());
    Some(key)
}

fn addressed(storage: Option<&ObjectKey>, space: FamilySpace, key: Option<&ObjectKey>)
    -> (out: Option<ObjectKey>)
    ensures
        out.is_some() == (space.address(storage, key).len() <= isize::MAX),
        out matches Some(q) ==> q.raw() == space.address(storage, key),
{
    ObjectKey::located(storage, space, key, |_| String::new()).ok()
}

// A provider coordinate is exact: neither the space nor the relative
// key can be changed without changing the address under the same root.
fn coordinate(
    storage: Option<&ObjectKey>, a: FamilySpace, b: FamilySpace, left: &ObjectKey, right: &ObjectKey,
) {
    if let Some(first) = addressed(storage, a, Some(left)) {
        if let Some(second) = addressed(storage, b, Some(right)) {
            proof {
                a.spelling();
                b.spelling();
                let n = match storage { Some(root) => root.raw().len() as int + 1, None => 0int };
                assert(first.raw()[n] == a.label()[0] && second.raw()[n] == b.label()[0]);
                assert(first.raw().skip(a.directory(storage).len() as int + 1) =~= left.raw());
                assert(second.raw().skip(b.directory(storage).len() as int + 1) =~= right.raw());
            }
            assert((first.raw() == second.raw()) == (a == b && left.raw() == right.raw()));
        }
    }
}

// Retirement samples a single mount when it checks custody. At a fixed
// space that comparison recovers the complete storage root, so it also
// fixes every other space used by the same provider open.
fn matched(
    a: Option<&ObjectKey>, b: Option<&ObjectKey>, sample: FamilySpace,
    other: FamilySpace, key: &ObjectKey,
) {
    if let Some(first) = addressed(a, sample, None) {
        if let Some(second) = addressed(b, sample, None) {
            let yes = sample.covers(a, &second);
            proof {
                if yes { assert(first.raw() =~= second.raw()); }
                if let Some(left) = a {
                    if let Some(right) = b {
                        assert(first.raw().take(left.raw().len() as int) =~= left.raw());
                        assert(second.raw().take(right.raw().len() as int) =~= right.raw());
                        assert(yes == (left.raw() == right.raw()));
                    } else { assert(!yes); }
                } else { assert(yes == b.is_none()); }
            }
            if yes {
                let left = addressed(a, other, Some(key));
                let peer = addressed(b, other, None);
                let right = match peer {
                    Some(prefix) => under(&prefix, key),
                    None => None,
                };
                let bytes = other.extent(a, Some(key));
                assert((bytes <= isize::MAX) == left.is_some());
                assert(left.is_some() == right.is_some());
                assert(left.is_some() ==> left.unwrap().raw() == right.unwrap().raw());
            }
        }
    }
}

proof fn hex_component(s: Seq<u8>)
    requires s.len() > 0, forall|i: int| 0 <= i < s.len() ==> fixed::valid(#[trigger] s[i]),
    ensures key_path::name(s),
{
    assert(fixed::valid(s[s.len() as int - 1]));
    assert(fixed::valid(s[0]));
    assert forall|i: int| 0 <= i < s.len() implies #[trigger] key_path::acceptable(s, i, true) by {
        assert(fixed::valid(s[i]));
    }
    if key_path::private_root(s) { assert(s[0] == 107); }
}

proof fn spelling(space: Seq<u8>, id: u64)
    requires space.len() == 32,
    ensures key_path::name(address::directory(space)), key_path::name(address::base(space, id)),
{
    let catalog = seq![99u8, 97, 116, 97, 108, 111, 103];
    assert forall|i: int| 0 <= i < catalog.len() implies
        #[trigger] key_path::acceptable(catalog, i, true) by {
        if i == 0 {} else if i == 1 {} else if i == 2 {} else if i == 3 {}
        else if i == 4 {} else if i == 5 {} else { assert(i == 6); }
    }
    assert(catalog.take(4)[0] == 99);
    assert(key_path::name(catalog));
    fixed::width(space);
    hex_component(fixed::hex(space));
    fixed::spelling(id, 16);
    hex_component(fixed::digits(id, 16));
    path::combine(catalog, fixed::hex(space));
    assert(address::directory(space) =~= catalog.push(47u8) + fixed::hex(space));
    path::combine(address::directory(space), fixed::digits(id, 16));
}

pub(super) fn scope(space: &[u8; 32]) -> (out: ObjectKey)
    ensures out.raw() == address::directory(space@), out.raw().len() == 72,
{
    let name = address::prefix(space, String::new());
    proof { spelling(space@, 0); }
    ObjectKey::validated(name).ok().unwrap()
}

pub(super) fn leaf(space: &[u8; 32], seq: u64) -> (out: ObjectKey)
    ensures out.raw() == address::base(space@, seq), out.raw().len() == 89,
{
    let name = address::key(space, seq, None, String::new());
    proof { spelling(space@, seq); }
    ObjectKey::validated(name).ok().unwrap()
}

// A provider may add another configured root before the mounted key.
// The listing request ends at a component boundary in either case.
fn flat(base: Option<&ObjectKey>, scope: ObjectKey, physical: &ObjectKey) -> (out: ObjectKey)
    requires
        key_path::child(scope.raw(), physical.raw()),
        physical.raw().len() <= isize::MAX,
        base matches Some(root) ==> root.raw().len() + 1 + physical.raw().len() <= isize::MAX,
    ensures out.raw() == physical.raw(),
{
    let key = physical.as_str();
    if let Some(root) = base {
        let written = under(root, physical).unwrap();
        let scoped = under(root, &scope).unwrap();
        let prefix = scoped.listing().unwrap();
        proof {
            let n = root.raw().len() as int;
            assert(written.raw().take(n) =~= root.raw());
            assert(written.raw()[n] == 47);
            assert(written.raw().skip(n + 1) =~= physical.raw());
            assert(written.raw().take(scoped.raw().len() as int + 1) =~= scoped.raw().push(47u8));
        }
        let row = ObjectKey::listed(Some(written.as_str()), base, Some(prefix.as_str()));
        row.ok().unwrap().unwrap()
    } else {
        let prefix = scope.listing().unwrap();
        assert(physical.raw().take(scope.raw().len() as int + 1) =~= scope.raw().push(47u8));
        let row = ObjectKey::listed(Some(key), None, Some(prefix.as_str()));
        row.ok().unwrap().unwrap()
    }
}

// A different component sharing the initial text of a directory is
// outside the request. This decision precedes parsing the rest of the row.
fn sibling(dir: ObjectKey, raw: &str)
    requires dir.raw().len() < isize::MAX,
        !key_path::child(dir.raw(), utf8::encode_utf8(raw@)),
{
    let scope = dir.listing().unwrap();
    let result = ObjectKey::listed(Some(raw), None, Some(scope.as_str()));
    proof {
        let n = dir.raw().len() as int;
        let bytes = utf8::encode_utf8(raw@);
        if bytes.len() > n && bytes.take(n + 1) == dir.raw().push(47u8) {
            assert(bytes.take(n + 1)[n] == 47);
            assert(bytes[n] == 47);
            assert(bytes.take(n) =~= dir.raw());
        }
    }
    assert(result == Ok(None));
}

proof fn suffix(label: Seq<u8>, opaque: Seq<u8>)
    requires
        label.len() > 0, label[0] != 107, opaque.len() == 32,
        forall|i: int| 0 <= i < label.len() ==> 48 <= #[trigger] label[i] <= 57 || 97 <= label[i] <= 122,
    ensures key_path::name(label.push(45u8) + fixed::hex(opaque)),
{
    fixed::width(opaque);
    let bytes = label.push(45u8) + fixed::hex(opaque);
    assert forall|i: int| 0 <= i < bytes.len() implies #[trigger] key_path::acceptable(bytes, i, true) by {
        if i < label.len() {
            assert(bytes[i] == label[i]);
        } else if i > label.len() {
            let j = i - label.len() - 1;
            assert(bytes[i] == fixed::hex(opaque)[j]);
            assert(fixed::valid(fixed::hex(opaque)[j]));
        }
    }
    assert(fixed::valid(fixed::hex(opaque)[63]));
    assert(bytes.last() == fixed::hex(opaque)[63]);
    assert(bytes.take(4)[0] == label[0]);
}

fn named(space: &[u8; 32], opaque: &[u8; 32], top: Option<u64>) -> (out: ObjectKey)
    ensures
        key_path::child(address::directory(space@), out.raw()),
        out.raw().len() == if top.is_some() { 154nat } else { 144nat },
        out.raw() == match top {
            Some(seq) => address::base(space@, seq).push(45u8) + fixed::hex(opaque@),
            None => address::directory(space@) + seq![47u8, 99, 101, 110, 115, 117, 115, 45] + fixed::hex(opaque@),
        },
{
    proof { spelling(space@, 0); fixed::width(space@); }
    let text = if let Some(seq) = top {
        let text = address::key(space, seq, Some(opaque), String::new());
        proof {
            let label = fixed::digits(seq, 16);
            fixed::spelling(seq, 16);
            assert(fixed::valid(label[0]));
            suffix(label, opaque@);
            let name = label.push(45u8) + fixed::hex(opaque@);
            path::combine(address::directory(space@), name);
            assert(utf8::encode_utf8(text@) =~= address::directory(space@).push(47u8) + name);
        }
        text
    } else {
        let text = address::snapshot(space, opaque, String::new());
        proof {
            let label = seq![99u8, 101, 110, 115, 117, 115];
            assert forall|i: int| 0 <= i < label.len() implies 97 <= #[trigger] label[i] <= 122 by {
                if i == 0 {} else if i == 1 {} else if i == 2 {} else if i == 3 {}
                else if i == 4 {} else { assert(i == 5); }
            }
            suffix(label, opaque@);
            let name = label.push(45u8) + fixed::hex(opaque@);
            path::combine(address::directory(space@), name);
            assert(utf8::encode_utf8(text@) =~= address::directory(space@).push(47u8) + name);
        }
        text
    };
    proof {
        assert(utf8::encode_utf8(text@).take(72) =~= address::directory(space@));
        assert(utf8::encode_utf8(text@)[72] == 47);
    }
    ObjectKey::validated(text).ok().unwrap()
}

// Round-trip any catalog descendant through the permanent physical register.
// The fit bound accounts for both separators and the 27-byte admission root.
fn reproject(
    provider: Option<&ObjectKey>, storage: Option<&ObjectKey>, dir: &ObjectKey, page: &ObjectKey,
) -> (out: ObjectKey)
    requires
        dir.raw().len() == 72, dir.raw().take(8) == routing::catalog().push(47u8),
        key_path::child(dir.raw(), page.raw()),
        FamilySpace::Register.directory(storage).len() + 29 + page.raw().len() <= isize::MAX,
        provider matches Some(root) ==> root.raw().len() + FamilySpace::Register.directory(storage).len() + 30 + page.raw().len() <= isize::MAX,
    ensures out.raw() == page.raw(),
{
    let given = page.as_str().as_bytes();
    proof { assert(given@.take(8) =~= dir.raw().take(8)); }
    assert(given@.take(8) =~= routing::catalog().push(47u8));
    assert(routing::below(routing::catalog(), page.raw()));
    register::catalog(page);
    let root = register::admission();
    let record = register::entry(&root, page);
    let family = routing::route(record.as_str().as_bytes()).unwrap();
    let space = family.space();
    assert(space is Register);
    let block = addressed(storage, space, Some(&record)).unwrap();
    let query = register::entry(&root, dir);
    let mount = addressed(storage, FamilySpace::Register, None).unwrap();
    let scope = under(&mount, &query).unwrap();
    proof {
        assert(block.raw() =~= scope.raw().push(47u8) + page.raw().skip(73));
        assert(block.raw().take(scope.raw().len() as int) =~= scope.raw());
        assert(block.raw()[scope.raw().len() as int] == 47);
    }
    let in_scope = block.is_under(&scope);
    assert(in_scope);
    let returned = flat(provider, scope, &block);

    let _ = record.as_str();
    proof {
        let n = mount.raw().len() as int;
        assert(block.raw().take(n) =~= mount.raw());
        assert(block.raw()[n] == 47);
        assert(block.raw().skip(n + 1) =~= record.raw());
    }
    let row = returned.strip_prefix(&mount).unwrap();
    proof {
        assert(row.raw() =~= record.raw());
        let n = root.raw().len() as int;
        assert(row.raw().take(n) =~= root.raw());
        assert(row.raw()[n] == 47);
        assert(row.raw().skip(n + 1) =~= given@);
    }
    assert(given@.take(72) =~= dir.raw());
    assert(given@[72] == 47);
    let listed = permanent::project(&row, &root, dir).ok().unwrap().unwrap();
    assert(listed.raw() =~= given@);
    listed
}

// A top or census record pays one row of retry allowance but never raises
// the child cursor, even when its digest or sequence spells another number.
fn opaque_record(
    provider: Option<&ObjectKey>, storage: Option<&ObjectKey>, space: &[u8; 32],
    opaque: &[u8; 32], top: Option<u64>, base: u64, credits: u64,
)
    requires
        FamilySpace::Register.directory(storage).len() + (if top.is_some() { 183nat } else { 173nat }) <= isize::MAX,
        provider matches Some(root) ==> root.raw().len() + FamilySpace::Register.directory(storage).len()
            + (if top.is_some() { 184nat } else { 174nat }) <= isize::MAX,
{
    let dir = scope(space);
    let name = named(space, opaque, top);
    assert(dir.raw().take(8) =~= routing::catalog().push(47u8));
    let listed = reproject(provider, storage, &dir, &name);
    let key = listed.as_str().as_bytes();
    let state = address::reservation(dir.as_str().as_bytes(), key, (base, credits));
    proof {
        assert forall|seq: u64| 0x8000_0000_0000_0000u64 <= seq < 0xc000_0000_0000_0000u64 &&
            key@ == dir.raw().push(47u8) + (#[trigger] fixed::digits(seq, 16)) implies
            (seq as int) < 0x8000_0000_0000_0000u64 + base as int by {
            fixed::spelling(seq, 16);
        }
        assert(address::covered(dir.raw(), key@, base));
    }
    assert(state.0 == base);
    assert(state.1 as int == if credits == u64::MAX { credits as int } else { credits as int + 1 });
}

// Every earlier child observed at the physical register prefix is
// reflected in the projected destination cursor. Neither a body nor
// a surviving unit object is needed for this reservation.
fn mounted(
    provider: Option<&ObjectKey>, storage: Option<&ObjectKey>, space: &[u8; 32], seq: u64,
    base: u64,
)
    requires
        0x8000_0000_0000_0000u64 <= seq < 0xc000_0000_0000_0000u64,
        FamilySpace::Register.directory(storage).len() + 118 <= isize::MAX,
        provider matches Some(root) ==> root.raw().len() + FamilySpace::Register.directory(storage).len() + 119 <= isize::MAX,
        base <= 0x4000_0000_0000_0000u64,
{
    let dir = scope(space);
    let page = leaf(space, seq);
    assert(page.raw().take(72) =~= dir.raw());
    assert(page.raw()[72] == 47);
    assert(dir.raw().take(8) =~= routing::catalog().push(47u8));
    let listed = reproject(provider, storage, &dir, &page);
    let mut next = address::observe(dir.as_str().as_bytes(), listed.as_str().as_bytes(), base);
    assert(0x8000_0000_0000_0000u64 + next as int > seq);
    if let Some(fresh) = readback::issue(&mut next) {
        assert(seq < fresh);
    }
}
}
