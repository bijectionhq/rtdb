//! Durable rebuild admission and publication for fence lineages.

use std::{collections::BTreeSet, num::NonZeroUsize};

use rtdb_blob::{ChildCursor, ChildRequest, ChildTail};
use rtdb_store::register::{CasOutcome, Tagged};
use rtdb_typed::fence::{FenceNamespace, LineageStamp};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    FenceEnrollment, FenceEnrollments, FenceLineages, HeldFenceLineage, hex_bytes, parse_namespace, register_error, registers_unavailable,
};

const REBUILD_PAGE: NonZeroUsize = NonZeroUsize::new(128).unwrap();

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum RebuildStatus {
    Draining { rebuild: Uuid },
    Published { rebuild: Uuid, lineage: HeldFenceLineage },
}

/// The durable state of the exact rebuild the caller requested.
pub enum FenceRebuild<'a> {
    Draining(FenceRebuildDrain<'a>),
    Published(PublishedFenceRebuild),
}

pub struct PublishedFenceRebuild(HeldFenceLineage);

impl PublishedFenceRebuild {
    pub fn stamp(self) -> Result<LineageStamp> { self.0.stamp() }
}

/// The observed drain marker binds subsequent writes to a namespace and rebuild.
pub struct FenceRebuildDrain<'a> {
    lineages: &'a FenceLineages,
    namespace: FenceNamespace,
    rebuild: Uuid,
    tag: rtdb_blob::Tag,
}

impl FenceRebuildDrain<'_> {
    pub async fn prepare_directory(&self, directory: &FenceEnrollments) -> Result<()> {
        let preceding = directory.preceding_directory_entries(self.namespace, self.rebuild).await?;
        self.lineages.require_rebuild(self.namespace, &self.tag).await?;
        directory.clear_preceding_directory(preceding).await
    }

    pub async fn enroll(&self, directory: &FenceEnrollments, enrollment: FenceEnrollment) -> Result<()> {
        directory.create(self.namespace, enrollment, Some(self.rebuild)).await
    }

    pub async fn publish(self, stamp: &LineageStamp) -> Result<()> {
        self.lineages.publish_rebuilt(self.namespace, stamp).await?;
        self.lineages.settle_installation(self.namespace).await?;
        self.lineages.complete_rebuild(self.namespace, self.rebuild, &self.tag, stamp).await
    }
}

impl FenceLineages {
    pub async fn begin_rebuild(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<FenceRebuild<'_>> {
        let Tagged { value, tag } = self.start_rebuild(namespace, rebuild).await?;
        Ok(match value {
            RebuildStatus::Draining { .. } => FenceRebuild::Draining(FenceRebuildDrain { lineages: self, namespace, rebuild, tag }),
            RebuildStatus::Published { lineage, .. } => FenceRebuild::Published(PublishedFenceRebuild(lineage)),
        })
    }

    /// The rebuilds of the cell that began and are not published. Every use of their lineages is refused until then.
    pub async fn open_rebuilds(&self) -> Result<BTreeSet<Uuid>> {
        let prefix = self.rebuilds.prefix(self.cell.as_str(), &[])?;
        let mut open = BTreeSet::new();
        let mut seen_tokens = BTreeSet::new();
        let mut cursor = None;
        loop {
            let page = self.rebuilds.list_children(&prefix, ChildRequest { limit: REBUILD_PAGE, cursor }).await.map_err(register_error)?;
            if page.unreadable != 0 || page.missing_names { return Err(registers_unavailable()); }
            // The family also keeps the censuses and the cursor of the disposal index, which no lineage names.
            for key in page.keys.iter().filter(|key| key.as_str().strip_prefix(prefix.as_str()).and_then(parse_namespace).is_some()) {
                if let Some(Tagged { value: RebuildStatus::Draining { rebuild }, .. }) = self.rebuilds.read(key).await.map_err(register_error)? {
                    open.insert(rebuild);
                }
            }
            cursor = match page.tail {
                ChildTail::End => return Ok(open),
                ChildTail::More(ChildCursor::Provider(token)) if seen_tokens.insert(token.as_str().to_owned()) => {
                    Some(ChildCursor::Provider(token))
                }
                ChildTail::More(cursor @ ChildCursor::Local(_)) => Some(cursor),
                ChildTail::More(_) | ChildTail::Unknown => return Err(registers_unavailable()),
            };
        }
    }

    pub(super) async fn require_available(&self, namespace: FenceNamespace) -> Result<Option<rtdb_blob::Tag>> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        match self.rebuilds.read(&key).await.map_err(register_error)? {
            Some(Tagged { value: RebuildStatus::Draining { .. }, .. }) => Err(registers_unavailable()),
            Some(Tagged { tag, .. }) => Ok(Some(tag)),
            None => Ok(None),
        }
    }

    async fn start_rebuild(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<Tagged<RebuildStatus>> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        loop {
            let held = self.rebuilds.read(&key).await.map_err(register_error)?;
            let prior = match held {
                None => None,
                Some(held) => match &held.value {
                    RebuildStatus::Draining { rebuild: active } if *active != rebuild => {
                        return Err(registers_unavailable());
                    }
                    RebuildStatus::Draining { .. } => return Ok(held),
                    RebuildStatus::Published { rebuild: prior, .. } if *prior == rebuild => return Ok(held),
                    _ => Some(held.tag),
                },
            };
            let value = RebuildStatus::Draining { rebuild };
            if let CasOutcome::Applied(tag) = self.rebuilds.cas(
                &key, prior.as_ref(), &value,
            ).await.map_err(register_error)? {
                return Ok(Tagged { tag, value });
            }
        }
    }

    async fn complete_rebuild(
        &self, namespace: FenceNamespace, rebuild: Uuid, drain_tag: &rtdb_blob::Tag, stamp: &LineageStamp,
    ) -> Result<()> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        let value = RebuildStatus::Published { rebuild, lineage: HeldFenceLineage::from(stamp) };
        if let CasOutcome::Applied(_) = self.rebuilds.cas(&key, Some(drain_tag), &value).await.map_err(register_error)? {
            return Ok(());
        }
        if self.rebuilds.read(&key).await.map_err(register_error)?.is_some_and(|held| {
            match held.value {
                RebuildStatus::Published { rebuild: prior, lineage } if prior == rebuild => {
                    lineage.stamp().is_ok_and(|known| &known == stamp)
                }
                _ => false,
            }
        }) {
            return Ok(());
        }
        Err(registers_unavailable())
    }

    async fn require_rebuild(&self, namespace: FenceNamespace, drain_tag: &rtdb_blob::Tag) -> Result<()> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        if self.rebuilds.read(&key).await.map_err(register_error)?.is_some_and(|held| &held.tag == drain_tag) {
            return Ok(());
        }
        Err(registers_unavailable())
    }
}
