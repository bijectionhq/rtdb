//! Intake and no-wake routing for a same-pool member read.

use std::{collections::BTreeSet, sync::Arc};

use logkeeper_contract::{EndCause, Head};
use rtdb_database::serving::{CROSS_POOL, FamilySubjectHistory};
use rtdb_log::{DatabaseLog, FreshCut, FreshProbe, log_error};
use rtdb_unit_store::{crypt::lineage, reclaim_ledger::CollectionRecords};
use rtdb_value::labels::ProtectedRowUnreadable;

use super::*;

pub enum FamilyMember {
    Hot,
    Dormant(Arc<DatabaseHandle>),
}

fn incomplete() -> Anomaly {
    Anomaly::from_code(
        rtdb_writer::errors::INCOMPLETE,
        "A family member has no settled readable head",
    )
}

impl PoolReads {
    pub fn family_subject_history(&self, member: DatabaseId) -> FamilySubjectHistory {
        FamilySubjectHistory::new(self.opener.clone(), self.log.database(member.uuid()))
    }

    pub async fn member_read_skew(
        &self,
        member: DatabaseId,
    ) -> Result<Option<std::time::Duration>> {
        self.opener.member_read_skew(member.uuid()).await
    }

    /// Resolve the root and its paging keys without taking a seat.
    pub async fn family_root(
        &self,
        name: &str,
        account: Option<&str>,
    ) -> Result<(DatabaseId, rtdb_database::read_tokens::ReadTokens)> {
        let root = self.admit(name, account).await?;
        let state = self.opener.reader_state(root.uuid()).await?;
        let tokens = rtdb_database::read_tokens::ReadTokens::new(
            root.uuid(),
            state.token_keys(),
            Arc::clone(self.opener.store()),
        );
        Ok((root, tokens))
    }

    /// Enumerate the live, disposing, and declared-loss descendants before taking member cuts.
    pub async fn family_members(&self, root: DatabaseId) -> Result<BTreeSet<DatabaseId>> {
        let store = self.opener.store().as_ref();
        let mut ancestor = lineage::lineage(store, root.uuid()).await?.parent();
        let mut ancestors = BTreeSet::from([root.uuid()]);
        while let Some(parent) = ancestor {
            if !ancestors.insert(parent) {
                return Err(incomplete());
            }
            let (_, head) = self.family_head(parent.into()).await?;
            if !matches!(head.value, Head::End { .. }) {
                return Err(ProtectedRowUnreadable.into());
            }
            ancestor = lineage::lineage(store, parent).await?.parent();
        }
        let receipts = CollectionRecords::new(store);
        let mut members = BTreeSet::new();
        let mut pending = vec![root.uuid()];
        while let Some(member) = pending.pop() {
            if members.contains(&member.into())
                || (member != root.uuid() && receipts.disposal_settled(member).await?.is_some())
            {
                continue;
            }
            let manifest = lineage::lineage(store, member).await?;
            let children = lineage::children(store, member).await?;
            if manifest.has_pending_child_edit()
                || manifest.edges.keys().any(|key| {
                    uuid::Uuid::try_parse(key).map_or(true, |child| !children.contains(&child))
                })
            {
                return Err(incomplete());
            }
            pending.extend(children);
            pending.extend(lineage::disposing_children(store, member).await?);
            pending.extend(
                lineage::loss_links(store, [member])
                    .await?
                    .into_iter()
                    .map(|(_, successor)| successor),
            );
            members.insert(member.into());
        }
        Ok(members)
    }

    async fn family_head(
        &self,
        member: DatabaseId,
    ) -> Result<(DatabaseLog, logkeeper_contract::Versioned<Head>)> {
        let db = Db(member.uuid());
        let records = self.registers.control_records();
        let cross_pool =
            || Anomaly::from_code(CROSS_POOL, "A family member belongs to another pool");
        if records
            .read_route(&self.cell, db)
            .await?
            .is_some_and(|route| route.value.pool != self.pool)
        {
            return Err(cross_pool());
        }
        let log = self.log.database(member.uuid());
        let head = log.head().await.map_err(log_error)?;
        log.check_head(&head.value).map_err(log_error)?;
        if matches!(
            &head.value,
            Head::End {
                cause: EndCause::Moved { .. },
                ..
            }
        ) {
            return Err(cross_pool());
        }
        let control = DatabaseLog::control_annex(&head).map_err(log_error)?;
        Standing::decode(&control)?.require_unquarantined(db)?;
        Ok((log, head))
    }

    /// Check the same tenant admission as a direct read by name.
    pub async fn admit_family_member(
        &self,
        member: DatabaseId,
        account: Option<&str>,
        coverage: &rtdb_trust::capability::Coverage,
    ) -> Result<()> {
        use rtdb_trust::capability::Coverage;
        self.family_head(member).await?;
        let audience = match coverage {
            Coverage::Cell => true,
            Coverage::Database { id, .. } => *id == member.0,
            Coverage::KeyRanges { ranges } => {
                let key = self.feed_key(member).await?;
                ranges.iter().any(|range| range.contains(&key))
            }
        };
        if !audience {
            return Err(ProtectedRowUnreadable.into());
        }
        if self
            .tenant_access(Db(member.uuid()))
            .await?
            .is_some_and(|access| !access.admits(account))
        {
            return Err(ProtectedRowUnreadable.into());
        }
        Ok(())
    }

    /// Inspect the local pool's head and open a checked read-only attachment if it has no writer.
    pub async fn family_member(&self, member: DatabaseId) -> Result<FamilyMember> {
        let (log, head) = self.family_head(member).await?;
        let reader = match &head.value {
            Head::Hot { .. } => return Ok(FamilyMember::Hot),
            Head::Cold(image) => {
                let fresh = FreshProbe::new(log.clone()).cut().await?;
                if !matches!(fresh, FreshCut::Cold { through, .. } if through == image.cut.through)
                {
                    return Err(incomplete());
                }
                self.opener.recorded_reader_at_head(log, head).await?
            }
            Head::End { .. } => self.opener.ended_member_reader(log, head).await?,
        };
        Ok(FamilyMember::Dormant(Arc::new(DatabaseHandle::open(
            Arc::new(reader),
        ))))
    }
}
