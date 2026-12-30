//! Keys that carry whose bytes they name.

/// `key` as it is known inside `scope`.
///
/// A map or a cache that several owners share takes a `ScopedKey` and never the bare `K`, so a lookup that says nothing of
/// its owner does not compile. The scope is part of equality and of the hash: the same `K` under two scopes is two keys.
/// Two scopes of one type differ only in value, so it is the holder of a scope, and never its caller, that builds the key.
///
/// ```
/// use rtdb_unit_contract::ObjectKey;
/// use rtdb_blob::ScopedKey;
/// let unit = ObjectKey::new("~objects/a/1").unwrap();
/// assert_ne!(ScopedKey::new(1_u64, unit.clone()), ScopedKey::new(2_u64, unit));
/// ```
///
/// A bare key is not a scoped one:
///
/// ```compile_fail,E0308
/// use rtdb_unit_contract::ObjectKey;
/// use rtdb_blob::ScopedKey;
/// fn cached(_: &ScopedKey<u64, ObjectKey>) {}
/// cached(&ObjectKey::new("~objects/a/1").unwrap());
/// ```
///
/// Neither is a key of another kind of scope:
///
/// ```compile_fail,E0308
/// use rtdb_unit_contract::ObjectKey;
/// use rtdb_blob::ScopedKey;
/// fn cached(_: &ScopedKey<u64, ObjectKey>) {}
/// cached(&ScopedKey::new([0_u8; 16], ObjectKey::new("~objects/a/1").unwrap()));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScopedKey<S, K> {
    scope: S,
    key: K,
}

impl<S, K> ScopedKey<S, K> {
    pub const fn new(scope: S, key: K) -> Self { Self { scope, key } }

    pub const fn scope(&self) -> &S { &self.scope }

    /// The key without its owner, for an act over every scope, as an erase is.
    pub const fn key(&self) -> &K { &self.key }
}
