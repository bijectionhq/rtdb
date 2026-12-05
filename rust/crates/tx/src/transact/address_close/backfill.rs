use std::collections::BTreeMap;

use ::store::{catalog::{PathDeclaration, PathKind, Validity}, keys, layout::catalog_place};
use rtdb_types::store::append::StoreWrite;
use rtdb_fold_persisted::store::{EpochIndexPath, StoreView, closure_fence::EPOCH_INDEX_BACKFILL};
use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;

use super::marker::ContributionKey;
use crate::transact::StoreAppend;

type ByteWrite = (Vec<u8>, Option<Vec<u8>>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    relation: String,
    path: String,
}

#[derive(Deserialize)]
struct Relation {
    validity: Validity,
    lifetime_micros: Option<i64>,
    retired: Option<i64>,
}

pub(super) fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb.store/epoch-index-backfill", "An epoch index backfill needs its ordered catalog path and exact effects")
}

pub(in crate::transact) fn requested(append: &StoreAppend) -> bool {
    append.writes.first().is_some_and(|write| write.key == EPOCH_INDEX_BACKFILL)
}

pub(in crate::transact) struct Backfill {
    request: Request,
}

impl Backfill {
    pub(in crate::transact) fn open(append: &StoreAppend) -> Result<Self> {
        let [marker, install, ..] = append.writes.as_slice() else { return Err(invalid()); };
        if marker.key != EPOCH_INDEX_BACKFILL || marker.key_stamp.is_some() || marker.value_stamp.is_some()
            || install.key_stamp.is_some() || install.value_stamp.is_some()
        {
            return Err(invalid());
        }
        let request: Request = serde_json::from_slice(marker.value.as_deref().ok_or_else(invalid)?).map_err(|_| invalid())?;
        let path: PathDeclaration = serde_json::from_slice(install.value.as_deref().ok_or_else(invalid)?).map_err(|_| invalid())?;
        if !keys::is_application_relation(&request.relation) || request.path.is_empty() || request.path.as_bytes().contains(&0)
            || install.key != keys::path(catalog_place(), &request.relation, &request.path)
            || path.kind != PathKind::Ordered || path.unique || path.columns.is_empty() || path.claims.is_some()
        {
            return Err(invalid());
        }
        Ok(Self { request })
    }

    pub(in crate::transact) fn admit(&self, view: &StoreView<'_>, install: &StoreWrite) -> Result<EpochIndexPath> {
        let key = keys::relation(catalog_place(), &self.request.relation);
        let relation: Relation = serde_json::from_slice(view.store_value(&key)?.ok_or_else(invalid)?).map_err(|_| invalid())?;
        if relation.validity != Validity::Acceptance || relation.lifetime_micros.is_some() || relation.retired.is_some()
            || view.store_value(&install.key)?.is_some_and(|before| Some(before) != install.value.as_deref())
        {
            return Err(invalid());
        }
        Ok(EpochIndexPath {
            relation: keys::relation_id(&self.request.relation),
            historical: keys::path_id(&self.request.relation, &self.request.path),
            compact: keys::current_path_id(&self.request.relation, &self.request.path),
        })
    }

    /// The receiver's inventory must describe the final emitted keys,
    /// including when arbitrarily many historical keys share the append.
    pub(in crate::transact) fn binds(
        native: &[ByteWrite], derived: &[ByteWrite], plain: &[ByteWrite], install: &StoreWrite,
    ) -> Result<()> {
        let mut catalog = derived.iter().chain(plain).filter(|(key, _)| *key == install.key);
        if !matches!(catalog.next(), Some((_, value)) if *value == install.value) || catalog.next().is_some() {
            return Err(invalid());
        }
        let mut expected = BTreeMap::new();
        for (key, value) in native {
            let Some(pointer) = ContributionKey::open(key) else { continue; };
            let Some(carrier) = value.as_deref().and_then(|value| pointer.carrier(value)) else { return Err(invalid()); };
            let Some((marker, payload)) = carrier.backfill_effect() else { continue; };
            if expected.insert(marker, (payload, false)).is_some() { return Err(invalid()); }
        }
        for (key, value) in derived.iter().chain(plain) {
            if let Some((payload, seen)) = expected.get_mut(key.as_slice()) {
                if *seen || value.as_deref() != Some(*payload) { return Err(invalid()); }
                *seen = true;
            }
        }
        if expected.values().any(|(_, seen)| !seen) { return Err(invalid()); }
        Ok(())
    }
}
