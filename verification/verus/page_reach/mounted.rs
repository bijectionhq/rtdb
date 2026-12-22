//! Catalog sequence reservations through the storage root and the
//! permanent admission directory. The caller supplies the same two
//! prefixes on publication and listing, with faithful UTF-8 conversion.

use crate::{
    address, fixed, path::{self, ObjectKey}, readback, routing,
};
use vstd::{prelude::*, utf8};

verus! {
fn under(dir: &ObjectKey, page: &ObjectKey) -> (out: Option<ObjectKey>)
    ensures
        out.is_some() == (dir.raw().len() + 1 + page.raw().len() <= isize::MAX),
        out matches Some(key) ==> key.raw() == dir.raw().push(47u8) + page.raw(),
{
    let key = dir.joined(page)?;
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

// Distinct logical keys cannot share a register in the same directory.
fn disjoint(root: &ObjectKey, left: &ObjectKey, right: &ObjectKey)
    requires left.raw() != right.raw(),
{
    if let Some(first) = under(root, left) {
        if let Some(second) = under(root, right) {
            assert(first.raw().skip(root.raw().len() as int + 1) =~= left.raw());
            assert(second.raw().skip(root.raw().len() as int + 1) =~= right.raw());
            assert(first.raw() != second.raw());
        }
    }
}

proof fn hex_chars(bytes: Seq<u8>)
    ensures forall|i: int| 0 <= i < 2 * bytes.len() ==> fixed::valid(#[trigger] fixed::hex(bytes)[i]),
    decreases bytes.len(),
{
    if bytes.len() > 0 {
        hex_chars(bytes.drop_last());
        fixed::width(bytes.drop_last());
        let n = 2 * bytes.len() - 2;
        assert forall|i: int| 0 <= i < 2 * bytes.len() implies
            fixed::valid(#[trigger] fixed::hex(bytes)[i]) by {
            if i < n {
                assert(fixed::hex(bytes)[i] == fixed::hex(bytes.drop_last())[i]);
            } else if i == n {} else { assert(i == n + 1); }
        }
    }
}

proof fn hex_component(s: Seq<u8>)
    requires s.len() > 0, forall|i: int| 0 <= i < s.len() ==> fixed::valid(#[trigger] s[i]),
    ensures path::name(s),
{
    assert(fixed::valid(s[s.len() as int - 1]));
    assert(fixed::valid(s[0]));
    assert forall|i: int| 0 <= i < s.len() implies #[trigger] path::acceptable(s, i, true) by {
        assert(fixed::valid(s[i]));
    }
    if path::private_root(s) { assert(s[0] == 107); }
}

proof fn spelling(space: Seq<u8>, id: u64)
    requires space.len() == 32,
    ensures path::name(address::directory(space)), path::name(address::base(space, id)),
{
    let catalog = seq![99u8, 97, 116, 97, 108, 111, 103];
    assert forall|i: int| 0 <= i < catalog.len() implies
        #[trigger] path::acceptable(catalog, i, true) by {
        if i == 0 {} else if i == 1 {} else if i == 2 {} else if i == 3 {}
        else if i == 4 {} else if i == 5 {} else { assert(i == 6); }
    }
    assert(catalog.take(4)[0] == 99);
    assert(path::name(catalog));
    hex_chars(space);
    fixed::width(space);
    hex_component(fixed::hex(space));
    fixed::spelling(id, 16);
    hex_component(fixed::digits(id, 16));
    path::combine(catalog, fixed::hex(space));
    assert(address::directory(space) =~= catalog.push(47u8) + fixed::hex(space));
    path::combine(address::directory(space), fixed::digits(id, 16));
}

// A provider may add another configured root before the mounted key.
// The listing request ends at a component boundary in either case.
fn flat(base: Option<&ObjectKey>, scope: ObjectKey, physical: &ObjectKey) -> (out: ObjectKey)
    requires
        path::child(scope.raw(), physical.raw()),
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
        !path::child(dir.raw(), utf8::encode_utf8(raw@)),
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

// Every earlier child observed at the physical register prefix is
// reflected in the projected destination cursor. Neither a body nor
// a surviving unit object is needed for this reservation.
fn mounted(
    provider: Option<&ObjectKey>, mount: &ObjectKey, permanent: &ObjectKey, space: &[u8; 32], seq: u64,
    directory: String, logical: String, base: u64,
)
    requires
        0x8000_0000_0000_0000u64 <= seq < 0xc000_0000_0000_0000u64,
        utf8::encode_utf8(directory@) == address::directory(space@),
        utf8::encode_utf8(logical@) == address::base(space@, seq),
        mount.raw().len() + permanent.raw().len() + 91 <= isize::MAX,
        provider matches Some(root) ==> root.raw().len() + mount.raw().len() + permanent.raw().len() + 92 <= isize::MAX,
        base <= 0x4000_0000_0000_0000u64,
{
    let given = address::key(space, seq, None);
    let prefix = address::prefix(space);
    assert(given@ == utf8::encode_utf8(logical@));
    assert(prefix@ == utf8::encode_utf8(directory@));
    proof { spelling(space@, seq); }
    let dir = ObjectKey::validated(directory).ok().unwrap();
    let page = ObjectKey::validated(logical).ok().unwrap();

    assert(given@.take(8) =~= routing::catalog().push(47u8));
    assert(routing::below(routing::catalog(), page.raw()));
    let family = routing::route(page.as_str().as_bytes()).unwrap();
    assert(family is CatalogPage);
    let record = under(permanent, &page).unwrap();
    let physical = under(mount, &record).unwrap();
    let query = under(permanent, &dir).unwrap();
    let scope = under(mount, &query).unwrap();
    proof {
        assert(physical.raw() =~= scope.raw().push(47u8) + fixed::digits(seq, 16));
        assert(physical.raw().take(scope.raw().len() as int) =~= scope.raw());
        assert(physical.raw()[scope.raw().len() as int] == 47);
    }
    let in_scope = physical.is_under(&scope);
    assert(in_scope);
    let returned = flat(provider, scope, &physical);

    let _ = record.as_str();
    proof {
        let n = mount.raw().len() as int;
        assert(physical.raw().take(n) =~= mount.raw());
        assert(physical.raw()[n] == 47);
        assert(physical.raw().skip(n + 1) =~= record.raw());
    }
    let row = returned.strip_prefix(mount).unwrap();
    proof {
        assert(row.raw() =~= record.raw());
        let n = permanent.raw().len() as int;
        assert(row.raw().take(n) =~= permanent.raw());
        assert(row.raw()[n] == 47);
        assert(row.raw().skip(n + 1) =~= given@);
    }
    let listed = row.strip_prefix(permanent).unwrap();
    assert(listed.raw() =~= given@);
    assert(listed.raw().take(72) =~= dir.raw());
    assert(listed.raw()[72] == 47);
    let local = listed.is_under(&dir);
    assert(local);

    let kind = routing::route(listed.as_str().as_bytes()).unwrap();
    let fenced = kind.requires_close();
    assert(kind is CatalogPage && fenced);
    let mut next = address::observe(dir.as_str().as_bytes(), listed.as_str().as_bytes(), base);
    assert(0x8000_0000_0000_0000u64 + next as int > seq);
    if let Some(fresh) = readback::issue(&mut next) {
        assert(seq < fresh);
    }
}
}
