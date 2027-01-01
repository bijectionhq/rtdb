//! Canonical relative keys in a mounted object space.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8};
use rtdb_storage_encoding::object::path::{allowed, below, is_name, reserved, starts};
#[cfg(verus_keep_ghost)]
pub(super) use rtdb_storage_encoding::object::path::{acceptable, child, name, normal, private_root};

/// Validated relative object key within a provider namespace or disjoint space. Keys are ordered as their texts (`super::order`).
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the text alone.")]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ObjectKey(String);

impl Clone for ObjectKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raw() == self.raw()))]
    fn clone(&self) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        Self(self.0.clone())
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    impl ObjectKey {
        pub closed spec fn raw(&self) -> Seq<u8> {
            utf8::encode_utf8(self.0@)
        }

        #[verifier::type_invariant]
        closed spec fn canonical(&self) -> bool {
            name(self.raw()) && self.raw().len() <= usize::MAX
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ObjectKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_ok() == name(utf8::encode_utf8(key@)),
        out matches Ok(result) ==> result.raw() == utf8::encode_utf8(key@),
        out matches Err(original) ==> original == key,
    ))]
    pub(super) fn validated(key: String) -> Result<Self, String> {
        if !is_name(key.as_str()) { return Err(key); }
        Ok(Self(key))
    }

    /// One object path component. Dot-prefixed names belong to the provider's control files.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == normal(utf8::encode_utf8(component@), false),
    ))]
    pub fn valid_component(component: &str) -> bool {
        allowed(component.as_bytes(), false)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures utf8::encode_utf8(out@) == self.raw(), name(self.raw()),
            utf8::valid_utf8(self.raw()), self.raw().len() <= usize::MAX,
    ))]
    pub fn as_str(&self) -> &str {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); utf8::encode_utf8_valid_utf8(self.0@); }
        self.0.as_str()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.raw() == directory.raw() || child(directory.raw(), self.raw())),
    ))]
    pub fn is_under(&self, directory: &ObjectKey) -> bool {
        let same = self.as_str().as_bytes() == directory.as_str().as_bytes();
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.raw() =~= directory.raw()); } }
        same || below(self.as_str(), directory.as_str())
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    /// Joining cannot introduce a component violation or change
    /// the first component that excludes the private root.
    pub proof fn combine(dir: Seq<u8>, suffix: Seq<u8>)
        requires name(dir), name(suffix),
        ensures name(dir.push(47u8) + suffix),
    {
        let raw = dir.push(47u8) + suffix;
        let n = dir.len() as int;
        assert(raw[n] == 47);
        assert(raw.last() == suffix.last());
        assert forall|i: int| 0 <= i < raw.len() implies #[trigger] acceptable(raw, i, true) by {
            if i < n {
                assert(acceptable(dir, i, true));
                if i > 0 { assert(raw[i - 1] == dir[i - 1]); }
            } else if i == n {
                assert(raw[n - 1] == dir.last());
            } else {
                let j = i - n - 1;
                assert(acceptable(suffix, j, true));
                assert(raw[i] == suffix[j]);
                if j > 0 { assert(raw[i - 1] == suffix[j - 1]); }
            }
        }
        if private_root(raw) {
            if n < 4 {
                assert(raw.take(4)[n] == 47u8);
                if n == 1 {} else if n == 2 {} else { assert(n == 3); }
            } else {
                assert(dir.take(4) =~= raw.take(4));
                if n > 4 { assert(dir[4] == raw[4]); }
            }
            assert(false);
        }
    }

    /// The caller checks the newly exposed first component separately.
    proof fn relative(raw: Seq<u8>, skip: int)
        requires normal(raw, true), 0 < skip <= raw.len(), raw[skip - 1] == 47,
        ensures normal(raw.skip(skip), true),
    {
        let suffix = raw.skip(skip);
        assert(skip < raw.len());
        assert(suffix.last() == raw.last());
        assert forall|i: int| 0 <= i < suffix.len() implies #[trigger] acceptable(suffix, i, true) by {
            assert(acceptable(raw, skip + i, true));
            if i > 0 { assert(suffix[i - 1] == raw[skip + i - 1]); }
        }
    }

    proof fn after_separator(raw: Seq<u8>, slash: int)
        requires utf8::valid_utf8(raw), 0 <= slash < raw.len(), raw[slash] == 47,
        ensures utf8::is_char_boundary(raw, slash + 1),
        decreases raw.len(),
    {
        let n = utf8::length_of_first_scalar(raw);
        if slash == 0 {
            assert(n == 1);
            reveal_with_fuel(utf8::is_char_boundary, 2);
        } else {
            utf8::is_char_boundary_iff_not_is_continuation_byte(raw, slash);
            assert(utf8::is_char_boundary(raw, slash));
            let next = utf8::pop_first_scalar(raw);
            assert(n <= slash) by {
                reveal_with_fuel(utf8::is_char_boundary, 2);
            }
            assert(next[slash - n] == 47);
            after_separator(next, slash - n);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires utf8::encode_utf8(raw@).len() < isize::MAX,
    ensures
        out@ == raw@.push('/'),
        utf8::encode_utf8(out@) == utf8::encode_utf8(raw@).push(47u8),
))]
fn delimited(raw: String) -> String {
    let mut path = raw;
    path.push('/');
    #[cfg(verus_keep_ghost)]
    proof! {
        utf8::encode_utf8_push(raw@, '/');
        assert((47u32 & 0x7Fu32) == 47u32) by (compute_only);
        assert(utf8::encode_scalar('/' as u32) =~= seq![47u8]);
        assert(utf8::encode_utf8(path@) =~= utf8::encode_utf8(raw@).push(47u8));
    }
    path
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ObjectKey {
    /// Construct a mount or one of its objects in a single caller buffer.
    /// No intermediate directory is allocated when retiring a physical name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires space.address(root, key).len() <= isize::MAX ==>
            call_requires(allocate, (space.address(root, key).len() as usize,)),
        ensures
            out.is_ok() == (space.address(root, key).len() <= isize::MAX),
            out matches Ok(q) ==> q.raw() == space.address(root, key),
            out matches Err(n) ==> n as int == if space.address(root, key).len() <= usize::MAX {
                space.address(root, key).len() as int
            } else { usize::MAX as int },
    ))]
    pub(crate) fn located<A: FnOnce(usize) -> String>(
        root: Option<&Self>, space: super::FamilySpace, key: Option<&Self>, allocate: A,
    ) -> Result<Self, usize> {
        let size = space.extent(root, key);
        if size > isize::MAX as usize { return Err(size); }
        let mut path = allocate(size);
        path.clear();
        let label = space.prefix();
        #[cfg(verus_keep_ghost)]
        proof! { space.spelling(); }
        if let Some(base) = root {
            let text = base.as_str();
            path.push_str(text);
            #[cfg(verus_keep_ghost)]
            proof! { assert(path@ =~= text@); }
            path = delimited(path);
            #[cfg(verus_keep_ghost)]
            proof! { combine(base.raw(), space.label()); }
        }
        #[cfg(verus_keep_ghost)]
        proof! { utf8::encode_utf8_concat(path@, label@); }
        path.push_str(label);
        #[cfg(verus_keep_ghost)]
        proof! { assert(utf8::encode_utf8(path@) =~= space.directory(root)); }
        if let Some(item) = key {
            path = delimited(path);
            let name = item.as_str();
            #[cfg(verus_keep_ghost)]
            proof! {
                combine(space.directory(root), item.raw());
                utf8::encode_utf8_concat(path@, name@);
            }
            path.push_str(name);
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(utf8::encode_utf8(path@) =~= space.address(root, key)); }
        Ok(Self(path))
    }

    /// Both operands have already been validated. Only the combined
    /// byte extent can prevent constructing the qualified key.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.raw().len() + 1 + suffix.raw().len() <= isize::MAX ==>
            call_requires(allocate, ((self.raw().len() + 1 + suffix.raw().len()) as usize,)),
        ensures
            out.is_some() == (self.raw().len() + 1 + suffix.raw().len() <= isize::MAX),
            out matches Some(k) ==> k.raw() == self.raw().push(47u8) + suffix.raw(),
    ))]
    pub(super) fn joined<A: FnOnce(usize) -> String>(&self, suffix: &Self, allocate: A) -> Option<Self> {
        let text = self.as_str();
        let base = text.as_bytes().len();
        let other = suffix.as_str();
        let size = base.checked_add(1)?.checked_add(other.as_bytes().len())?;
        if size > isize::MAX as usize { return None; }
        let mut path = allocate(size);
        path.clear();
        path.push_str(text);
        #[cfg(verus_keep_ghost)]
        proof! { assert(path@ =~= text@); }
        path = delimited(path);
        path.push_str(other);
        #[cfg(verus_keep_ghost)]
        proof! {
            combine(self.raw(), suffix.raw());
            utf8::encode_utf8_concat(text@.push('/'), other@);
            assert(utf8::encode_utf8(path@) =~= self.raw().push(47u8) + suffix.raw());
        }
        Some(Self(path))
    }

    /// Slice only after a complete delimiter, including on an untrusted
    /// listing string that has not passed the path grammar yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == child(base.raw(), utf8::encode_utf8(path@)),
        out matches Some(rest) ==>
            utf8::encode_utf8(rest@) == utf8::encode_utf8(path@).skip(base.raw().len() as int + 1) &&
            utf8::encode_utf8(path@) == base.raw().push(47u8) + utf8::encode_utf8(rest@),
    ))]
    pub(super) fn suffix<'a>(path: &'a str, base: &ObjectKey) -> Option<&'a str> {
        if !below(path, base.as_str()) { return None; }
        let slash = base.as_str().as_bytes().len();
        #[cfg(verus_keep_ghost)]
        proof! {
            utf8::encode_utf8_valid_utf8(path@);
            after_separator(utf8::encode_utf8(path@), slash as int);
        }
        let rest = path.split_at(slash + 1).1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(utf8::encode_utf8(rest@) =~= utf8::encode_utf8(path@).skip(slash + 1));
            assert(utf8::encode_utf8(path@) =~= base.raw().push(47u8) + utf8::encode_utf8(rest@));
        }
        Some(rest)
    }

    /// A valid nested name can expose the private root after a strip.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (child(prefix.raw(), self.raw()) &&
            !private_root(self.raw().skip(prefix.raw().len() as int + 1))),
        out matches Some(k) ==> self.raw() == prefix.raw().push(47u8) + k.raw(),
    ))]
    pub fn strip_prefix(&self, prefix: &ObjectKey) -> Option<Self> {
        let rest = Self::suffix(self.as_str(), prefix)?;
        if reserved(rest.as_bytes()) { return None; }
        #[cfg(verus_keep_ghost)]
        proof! { relative(self.raw(), prefix.raw().len() as int + 1); }
        Some(Self(rest.to_owned()))
    }

    /// A provider directory ends with a slash. Consume the qualified
    /// key so the delimiter can share its existing allocation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (self.raw().len() < isize::MAX),
        out matches Some(text) ==> utf8::encode_utf8(text@) == self.raw().push(47u8),
    ))]
    pub(super) fn listing(self) -> Option<String> {
        if self.as_str().as_bytes().len() >= isize::MAX as usize { return None; }
        Some(delimited(self.0))
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn logical(path: Seq<u8>) -> Result<Option<Seq<u8>>, ()> {
        if private_root(path) { Ok(None) }
        else if normal(path, true) { Ok(Some(path)) }
        else { Err(()) }
    }

    pub open spec fn project(
        input: Option<&str>, base: Option<&ObjectKey>, requested: Option<&str>,
    ) -> Result<Option<Seq<u8>>, ()> {
        if let Some(text) = input {
            let b = utf8::encode_utf8(text@);
            if requested matches Some(p) && {
                let prefix = utf8::encode_utf8(p@);
                prefix.len() > b.len() || b.take(prefix.len() as int) != prefix
            } { Ok(None) }
            else if let Some(root) = base {
                if child(root.raw(), b) { logical(b.skip(root.raw().len() as int + 1)) }
                else { Err(()) }
            } else { logical(b) }
        } else { Err(()) }
    }

    pub(super) open spec fn result(answer: Result<Option<ObjectKey>, ()>) -> Result<Option<Seq<u8>>, ()> {
        match answer {
            Ok(Some(key)) => Ok(Some(key.raw())),
            Ok(None) => Ok(None),
            Err(()) => Err(()),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ObjectKey {
    /// An outside row is skipped. A missing name, malformed in-scope
    /// row or a wrong storage root makes the listing incomplete.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures result(out) == project(input, base, requested),
    ))]
    pub(super) fn listed(
        input: Option<&str>, base: Option<&Self>, requested: Option<&str>,
    ) -> Result<Option<Self>, ()> {
        let Some(raw) = input else { return Err(()); };
        if let Some(prefix) = requested {
            if !starts(raw.as_bytes(), prefix.as_bytes()) { return Ok(None); }
        }
        let key = if let Some(root) = base {
            let Some(name) = Self::suffix(raw, root) else { return Err(()); };
            name
        } else { raw };
        let bytes = key.as_bytes();
        if reserved(bytes) { return Ok(None); }
        if !allowed(bytes, true) { return Err(()); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes.len() <= usize::MAX); }
        Ok(Some(Self(key.to_owned())))
    }

    /// A page of direct children counts any unusable row as unreadable.
    /// A projected key must have exactly one component after the requested directory.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match project(input, base, Some(physical_prefix)) {
            Ok(Some(path)) => if child(directory.raw(), path)
                && normal(path.skip(directory.raw().len() as int + 1), false) {
                out matches Some(key) && key.raw() == path
            } else { out is None },
            Ok(None) | Err(()) => out is None,
        },
    ))]
    pub fn listed_child(
        input: Option<&str>, base: Option<&Self>, physical_prefix: &str, directory: &Self,
    ) -> Option<Self> {
        let Ok(Some(key)) = Self::listed(input, base, Some(physical_prefix)) else { return None };
        let component = Self::suffix(key.as_str(), directory)?;
        if Self::valid_component(component) { Some(key) } else { None }
    }

    /// The flat listing emits a nested key only through its first directory below the request.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> child(directory.raw(), self.raw()),
        out matches Some(text) ==> {
            let name = utf8::encode_utf8(text@);
            let start = directory.raw().len() as int + 1;
            &&& start <= name.len() <= self.raw().len()
            &&& name == self.raw().take(name.len() as int)
            &&& name.len() == self.raw().len() || name.last() == 47
            &&& forall|i: int| start <= i < name.len() - 1 ==> #[trigger] self.raw()[i] != 47
        },
    ))]
    pub fn child_listing_name<'a>(&'a self, directory: &Self) -> Option<&'a str> {
        let text = self.as_str();
        if !below(text, directory.as_str()) { return None; }
        let raw = text.as_bytes();
        let start = directory.as_str().as_bytes().len() + 1;
        let mut i = start;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                raw@ == self.raw(),
                child(directory.raw(), self.raw()),
                utf8::encode_utf8(text@) == raw@,
                utf8::valid_utf8(raw@),
                start == directory.raw().len() + 1,
                start <= i <= raw.len(),
                forall|j: int| start <= j < i ==> #[trigger] raw@[j] != 47,
            decreases raw.len() - i,
        ))]
        while i < raw.len() {
            if raw[i] == b'/' {
                #[cfg(verus_keep_ghost)]
                proof! { after_separator(raw@, i as int); }
                let name = text.split_at(i + 1).0;
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(utf8::encode_utf8(name@) =~= raw@.take(i + 1));
                    assert(utf8::encode_utf8(name@).last() == raw@[i as int]);
                }
                return Some(name);
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(raw@ =~= raw@.take(raw@.len() as int)); }
        Some(text)
    }

    /// A delimiter response names exactly one valid component, including the final slash in the wire name only.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> (raw@.len() > prefix@.len()
            && raw@.take(prefix@.len() as int) == prefix@ && raw@.last() == 47
            && normal(raw@.subrange(prefix@.len() as int, raw@.len() - 1), false)),
        out matches Some((start, end)) ==> start == prefix@.len() && start < end && end + 1 == raw@.len(),
    ))]
    pub fn directory_bounds(raw: &[u8], prefix: &[u8]) -> Option<(usize, usize)> {
        let start = prefix.len();
        if raw.len() <= start || !starts(raw, prefix) { return None; }
        let end = raw.len() - 1;
        if raw[end] != b'/' || !allowed(&raw[start..end], false) { return None; }
        Some((start, end))
    }
}
