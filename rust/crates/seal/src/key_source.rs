use std::{fmt, marker::PhantomData};

use bytes::Bytes;
use logkeeper_contract::effects::Entropy;
use rtdb_value::error::Result;
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

/// A statically typed key source.
///
/// Key-source marker types are declared by their owning crates (for example `rtdb-keys` and
/// `rtdb-scratch`), never here. Each source supplies a distinct domain separation tag so two
/// sources cannot cross-open at compile time or on the wire.
pub trait KeySource: Send + Sync + 'static {
    const DOMAIN: &'static str;
}

/// 32 bytes of symmetric key material typed by its [`KeySource`].
///
/// Zeroized on drop and never printed by `Debug`.
#[derive(Clone)]
pub struct KeyMaterial<S: KeySource> {
    bytes: Zeroizing<[u8; 32]>,
    _source: PhantomData<fn() -> S>,
}

impl<S: KeySource> KeyMaterial<S> {
    pub fn new(bytes: [u8; 32]) -> Self {
        Self::from_zeroizing(Zeroizing::new(bytes))
    }

    pub fn from_zeroizing(bytes: Zeroizing<[u8; 32]>) -> Self {
        Self { bytes, _source: PhantomData }
    }

    pub fn from_secret(bytes: Zeroizing<[u8; 32]>) -> Self {
        Self::from_zeroizing(bytes)
    }

    pub fn copy_from(bytes: &[u8; 32]) -> Self {
        let mut material = Zeroizing::new([0; 32]);
        material.copy_from_slice(bytes);
        Self::from_zeroizing(material)
    }

    pub fn random(entropy: &dyn Entropy) -> Result<Self> {
        let mut bytes = Zeroizing::new([0u8; 32]);
        entropy.fill_bytes(&mut *bytes).map_err(rtdb_effects::entropy_failed)?;
        Ok(Self::from_zeroizing(bytes))
    }

    pub fn expose(&self) -> &[u8; 32] {
        &self.bytes
    }
}

impl<S: KeySource> PartialEq for KeyMaterial<S> {
    fn eq(&self, other: &Self) -> bool {
        bool::from(self.bytes.as_slice().ct_eq(other.bytes.as_slice()))
    }
}

impl<S: KeySource> Eq for KeyMaterial<S> {}

impl<S: KeySource> fmt::Debug for KeyMaterial<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "KeyMaterial({})", S::DOMAIN)
    }
}

/// Sealed bytes typed by the [`KeySource`] that sealed them.
pub struct Sealed<S: KeySource> {
    bytes: Bytes,
    _source: PhantomData<fn() -> S>,
}

impl<S: KeySource> Clone for Sealed<S> {
    fn clone(&self) -> Self {
        Self { bytes: self.bytes.clone(), _source: PhantomData }
    }
}

impl<S: KeySource> fmt::Debug for Sealed<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sealed")
            .field("domain", &S::DOMAIN)
            .field("len", &self.bytes.len())
            .finish()
    }
}

impl<S: KeySource> PartialEq for Sealed<S> {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl<S: KeySource> Eq for Sealed<S> {}

impl<S: KeySource> std::hash::Hash for Sealed<S> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.bytes.hash(state);
    }
}

impl<S: KeySource> Sealed<S> {
    pub fn from_bytes(bytes: impl Into<Bytes>) -> Self {
        Self {
            bytes: bytes.into(),
            _source: PhantomData,
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Bytes {
        self.bytes
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

/// Consumer-built authenticated associated data (AAD) binding.
///
/// Every part is length-prefixed with its big-endian `u64` length so distinct tuples cannot
/// collide across field boundaries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    encoded: Vec<u8>,
}

impl Binding {
    pub fn new(purpose: &'static str) -> Self {
        let mut binding = Self {
            encoded: Vec::with_capacity(8 + purpose.len()),
        };
        binding.push_part(purpose.as_bytes());
        binding
    }

    pub fn with_part(mut self, part: &[u8]) -> Self {
        self.push_part(part);
        self
    }

    pub fn with_str(self, part: &str) -> Self {
        self.with_part(part.as_bytes())
    }

    pub fn with_u64(self, value: u64) -> Self {
        self.with_part(&value.to_be_bytes())
    }

    pub fn push_part(&mut self, part: &[u8]) {
        self.encoded.extend_from_slice(&(part.len() as u64).to_be_bytes());
        self.encoded.extend_from_slice(part);
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.encoded
    }
}
