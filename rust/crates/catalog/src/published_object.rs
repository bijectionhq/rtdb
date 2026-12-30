//! Physical objects and seals recorded in published descriptors.

use rtdb_unit_contract::key::ObjectKey;
use rtdb_keys::names::UnitSeal;
use rtdb_storage_encoding::object::{ObjectName, published_object_key};
use rtdb_store::ExpectedObject;
use rtdb_value::error::{Anomaly, Result};

use crate::{proto::{self as catalog_pb, publication}, trie_catalog_step};

/// The record of what a unit's stored bytes are sealed under, if they are sealed.
pub fn sealed_under(seal: Option<(UnitSeal, u32)>) -> Option<publication::SealedUnder> {
    seal.map(|(seal, pages)| publication::SealedUnder {
        lineage: Some(seal.lineage.0.to_vec()), keyring: Some(seal.keyring.to_vec()), object: Some(u32::from(seal.object)),
        pages: Some(pages), overlay: None,
    })
}

/// One object a published trie's descriptor names: its name, the key a reader reads it under, and what the descriptor
/// records of its stored bytes.
#[derive(Clone, Debug, PartialEq)]
pub struct PublishedObject {
    pub name: ObjectName,
    /// The object's own key, or the key of its page view where a reader's view of the descriptor overlays pages of it.
    pub key: ObjectKey,
    /// Typed page view when a reader's view overlays patched pages onto the base unit.
    pub view: Option<rtdb_unit_contract::page_view::PageView>,
    /// The digest of the object's stored bytes and its length, when the descriptor records the digest; never for a page
    /// view, whose bytes no stored digest covers.
    pub expected: Option<ExpectedObject>,
}

impl PublishedObject {
    pub fn source(&self) -> rtdb_unit_contract::page_view::UnitSource<'_> {
        match &self.view {
            Some(view) => rtdb_unit_contract::page_view::UnitSource::View(view),
            None => rtdb_unit_contract::page_view::UnitSource::Unit(&self.key),
        }
    }

    pub(super) fn of(object: &Option<catalog_pb::publication::PhysicalObject>, what: &str) -> Result<Self> {
        let object = object.as_ref().ok_or_else(|| invalid(format!("A published file has no {what} object")))?;
        Self::from_wire(object, what)
    }

    pub(super) fn from_wire(object: &catalog_pb::publication::PhysicalObject, what: &str) -> Result<Self> {
        let name: ObjectName = object.name.clone().ok_or_else(|| invalid(format!("A published file has no {what} object")))?.try_into()?;
        let sha256 = object.sha256.as_deref()
            .map(|bytes| {
                if !trie_catalog_step::sha256_len_valid(bytes.len()) {
                    return Err(invalid(format!("A published file's {what} digest is not 32 bytes")));
                }
                <[u8; 32]>::try_from(bytes).map_err(|_| invalid(format!("A published file's {what} digest is not 32 bytes")))
            })
            .transpose()?;
        let key = object_key(published_object_key(name)?)?;
        match object.sealed.as_ref().and_then(|sealed| sealed.overlay.as_ref()) {
            Some(overlay) => {
                let view = crate::page_view::page_view(key, overlay)
                    .map_err(|error| invalid(format!("A published file's {what} overlay is malformed: {error}")))?;
                let view_key = view.key()
                    .map_err(|error| invalid(format!("A published file's {what} overlay is malformed: {error}")))?;
                Ok(Self { name, key: view_key, view: Some(view), expected: None })
            }
            None => Ok(Self { name, key, view: None, expected: sha256.map(|sha256| ExpectedObject { sha256, length: object.length }) }),
        }
    }
}

fn object_key(key: String) -> Result<ObjectKey> {
    ObjectKey::new(key).map_err(|error| Anomaly::from_code(crate::errors::TRIE_OBJECT_KEY, error.to_string()))
}

pub(super) fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_TRIE_CATALOG, message.to_string()) }
