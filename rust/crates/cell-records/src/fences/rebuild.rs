//! Durable rebuild admission and publication for fence lineages.

use std::{collections::BTreeSet, num::NonZeroUsize};

use rtdb_blob::{ChildCursor, ChildRequest, ChildTail, ListingWalk};
use rtdb_store::register::{Attempts, CasOutcome, Expected, RegisterKey, Ruling, Tag, Tagged};
use rtdb_typed::fence::{FenceNamespace, LineageStamp};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    FenceEnrollment, FenceEnrollments, FenceLineages, HeldFenceLineage, change, hex_bytes, parse_namespace, read_error,
    mark_step::{Mark, OtherRebuild, began, complete_names, confirms_publication, marking, open_rebuild, usable},
    registers_unavailable, step, write_error,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drain_step;

const REBUILD_PAGE: NonZeroUsize = NonZeroUsize::new(128).unwrap();

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum RebuildStatus {
    Draining { rebuild: Uuid },
    Published { rebuild: Uuid, lineage: HeldFenceLineage },
}

impl RebuildStatus {
    pub(super) fn mark(&self) -> Mark {
        match self {
            Self::Draining { rebuild } => Mark::Draining(rebuild.as_u128()),
            Self::Published { rebuild, .. } => Mark::Published(rebuild.as_u128()),
        }
    }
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
    tag: Tag,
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

    /// Ends the rebuild with the lineage that the ledgers gave, or with the one that stands where no ledger recorded a later one.
    pub async fn publish(self, recovered: Option<&LineageStamp>) -> Result<LineageStamp> {
        let settled = self.lineages.publish_rebuilt(self.namespace, recovered).await?;
        self.lineages.settle_installation(self.namespace).await?;
        self.lineages.complete_rebuild(self.namespace, self.rebuild, &self.tag, &settled).await?;
        Ok(settled)
    }
}

impl FenceLineages {
    /// Marks the lineage as draining for `rebuild`, or finds that mark. While it stands the cell refuses every read, switch and
    /// ordinary enrollment of the lineage, and the writers that were drained refuse its fence writes. Only the same
    /// rebuild, repeated, ends that. Another rebuild of the lineage is refused until then.
    pub async fn begin_rebuild(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<FenceRebuild<'_>> {
        let Tagged { value, tag } = self.start_rebuild(namespace, rebuild).await?;
        Ok(match value {
            RebuildStatus::Draining { .. } => FenceRebuild::Draining(FenceRebuildDrain { lineages: self, namespace, rebuild, tag }),
            RebuildStatus::Published { lineage, .. } => FenceRebuild::Published(PublishedFenceRebuild(lineage)),
        })
    }

    /// Whether `rebuild` marked or published this lineage before, so that a repeat of it only goes on.
    pub async fn rebuild_began(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<bool> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        let held = self.rebuilds.read(&key).await.map_err(read_error)?;
        Ok(began(held.map(|row| row.value.mark()), rebuild.as_u128()))
    }

    /// Refuses a rebuild that would have no lineage to end with: none stands, and the ledgers gave none. Its mark would
    /// stay for ever. The rule is the one that [`FenceRebuildDrain::publish`] ends with, and no lineage is ever deleted.
    pub async fn require_known(&self, namespace: FenceNamespace, recovered: Option<&LineageStamp>) -> Result<()> {
        let key = self.store.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        let standing = self.store.read(&key).await.map_err(read_error)?.map(|held| held.value.store_epoch);
        match step::rebuilt(standing, recovered.map(|stamp| stamp.issuer().store_epoch)) {
            Ruling::Write(()) | Ruling::Keep => Ok(()),
            Ruling::Refuse(()) => Err(Anomaly::from_code(rtdb_typed::errors::FENCE_REBUILD_UNKNOWN,
                "The cell has no record of this fence lineage, and no ledger recorded it, so nothing was marked. Check its name")),
        }
    }

    /// The rebuilds of the cell that began and are not published. Every use of their lineages is refused until then.
    pub async fn open_rebuilds(&self) -> Result<BTreeSet<Uuid>> {
        let prefix = self.rebuilds.prefix(self.cell.as_str(), &[])?;
        let mut open = BTreeSet::new();
        let mut walk = ListingWalk::begin();
        let mut cursor = None;
        loop {
            let page = self.rebuilds.list_children(&prefix, ChildRequest { limit: REBUILD_PAGE, cursor }).await.map_err(read_error)?;
            if !complete_names(page.unreadable, page.missing_names) { return Err(registers_unavailable()); }
            // The family also keeps the censuses and the cursor of the disposal index, which no lineage names.
            for key in page.keys.iter().filter(|key| key.as_str().strip_prefix(prefix.as_str()).and_then(parse_namespace).is_some()) {
                open.extend(self.draining(key).await?);
            }
            cursor = next_cursor(&mut walk, page.tail)?;
            if cursor.is_none() { return Ok(open); }
        }
    }

    /// The rebuild that drains the lineage of a listed mark.
    async fn draining(&self, key: &RegisterKey) -> Result<Option<Uuid>> {
        let held = self.rebuilds.read(key).await.map_err(read_error)?;
        Ok(open_rebuild(held.map(|row| row.value.mark())).map(Uuid::from_u128))
    }

    pub(super) async fn require_available(&self, namespace: FenceNamespace) -> Result<Option<Tag>> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        match self.rebuilds.read(&key).await.map_err(read_error)? {
            Some(held) if !usable(Some(held.value.mark())) => Err(registers_unavailable()),
            held => Ok(held.map(|held| held.tag)),
        }
    }

    async fn start_rebuild(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<Tagged<RebuildStatus>> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        change(&self.rebuilds, &key, Attempts::Unbounded, |held| match marking(held.map(RebuildStatus::mark), rebuild.as_u128()) {
            Ruling::Refuse(OtherRebuild) => Ruling::Refuse(registers_unavailable()),
            Ruling::Keep => Ruling::Keep,
            Ruling::Write(drains) => Ruling::Write(RebuildStatus::Draining { rebuild: Uuid::from_u128(drains) }),
        }).await?.ok_or_else(registers_unavailable)
    }

    async fn complete_rebuild(
        &self, namespace: FenceNamespace, rebuild: Uuid, drain_tag: &Tag, stamp: &LineageStamp,
    ) -> Result<()> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        let value = RebuildStatus::Published { rebuild, lineage: HeldFenceLineage::from(stamp) };
        // The tag names this drain. The same rebuild can drain again after another one was published.
        let refused = match self.rebuilds.cas(Expected::held(drain_tag), &value).await {
            Ok(CasOutcome::Applied(_)) => return Ok(()),
            Ok(CasOutcome::Conflict) => registers_unavailable(),
            Err(error) => write_error(error),
        };
        // A write without an answer stays without one unless the read confirms it.
        if self.reads_published(&key, rebuild, stamp).await { Ok(()) } else { Err(refused) }
    }

    /// Whether the mark, read again, says that `rebuild` published `stamp`. A read that fails says nothing.
    async fn reads_published(&self, key: &RegisterKey, rebuild: Uuid, stamp: &LineageStamp) -> bool {
        let Ok(Some(Tagged { value: RebuildStatus::Published { rebuild: prior, lineage }, .. })) = self.rebuilds.read(key).await else {
            return false;
        };
        let same_lineage = drain_step::is_own(lineage.stamp().ok().map(|known| &known == stamp));
        confirms_publication(prior.as_u128(), rebuild.as_u128(), same_lineage)
    }

    async fn require_rebuild(&self, namespace: FenceNamespace, drain_tag: &Tag) -> Result<()> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        let held = self.rebuilds.read(&key).await.map_err(read_error)?;
        if drain_step::is_own(held.map(|held| &held.tag == drain_tag)) { Ok(()) } else { Err(registers_unavailable()) }
    }
}

/// Where the walk goes on behind a page, `None` at its end. A page that does not say where it ends refuses the walk.
fn next_cursor(walk: &mut ListingWalk, tail: ChildTail) -> Result<Option<ChildCursor>> {
    match tail {
        ChildTail::End => Ok(None),
        ChildTail::More(ChildCursor::Provider(token)) => {
            walk.advance(Some(token.clone()), None).map_err(|_| registers_unavailable())?;
            Ok(Some(ChildCursor::Provider(token)))
        }
        ChildTail::More(cursor @ ChildCursor::Local(_)) => Ok(Some(cursor)),
        ChildTail::Unknown => Err(registers_unavailable()),
    }
}
