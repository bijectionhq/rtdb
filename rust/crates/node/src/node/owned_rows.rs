use std::sync::Arc;

use rtdb_columnar::EntityIdRef;
use rtdb_query::{QueryContext, QueryCursor};
use rtdb_types::{Anomaly, Interval, Result, Timestamp, TransactionKey};

use super::{AwaitAuthority, OwnedRangeWitness, OwnedReadSession, historical_owned_read, lifetime_read_unavailable};

pub struct OwnedRowReader<'a> {
    pub(super) held: &'a OwnedReadSession,
}

/// A held history cursor that can issue relation evidence only after successful exhaustion.
pub struct OwnedValidHistory<'a> {
    held: &'a OwnedReadSession,
    relation: &'a rtdb_types::OwnedRelation,
    cursor: Option<QueryCursor>,
    at_head: bool,
    region: Option<OwnedRangeWitness>,
    complete: bool,
    failed: bool,
}

impl OwnedValidHistory<'_> {
    pub fn runtime_schema(&self) -> Option<&rtdb_plan::Schema> {
        self.cursor.as_ref().map(QueryCursor::runtime_schema)
    }

    pub async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::OwnedBatch>> {
        if self.failed {
            return Err(Anomaly::fault("rtdb.owned/history-read", "An owned history cursor failed"));
        }
        self.held.check_relation(self.relation)?;
        let result = match &mut self.cursor {
            Some(cursor) => cursor.next_batch().await,
            None => Ok(None),
        };
        self.complete = matches!(&result, Ok(None));
        self.failed = result.is_err();
        result
    }

    pub fn witness(&self) -> Result<Option<OwnedRangeWitness>> {
        if !self.complete || self.failed {
            return Err(Anomaly::fault("rtdb.owned/history-read", "Owned history must complete before issuing evidence"));
        }
        if let Some(region) = &self.region {
            self.held.check_relation(self.relation)?;
            Ok(Some(region.clone()))
        } else if self.at_head {
            self.held.relation_witness(self.relation)
        } else {
            self.held.check_relation(self.relation)?;
            Ok(None)
        }
    }
}

impl<'a> OwnedRowReader<'a> {
    pub async fn open_point(&self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId) -> Result<Option<QueryCursor>> {
        self.open_point_at(relation, id, None).await
    }

    /// Reads the business-valid instant while retaining this session's original system cut.
    pub async fn open_point_at(
        &self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId, valid_at: Option<Timestamp>,
    ) -> Result<Option<QueryCursor>> {
        self.held.admit_access().await?;
        self.held.require_scoped_relation(relation)?;
        if let Some(scope) = &self.held.historical {
            self.held.check_point_purge_floor(relation, id, scope.publication.system_time).await?;
        }
        if valid_at.is_none() && relation.world().is_none()
            && rtdb_query::read_owned_relation_schema(Arc::clone(&self.held.context), &self.held.owner, relation)
                .await?.is_some_and(|(schema, _)| schema.requires_bounded_period())
        {
            return Err(rtdb_types::Anomaly::incorrect(
                "rtdb.owned/validity-policy", "A bounded-period point requires an explicit valid instant",
            ));
        }
        let lifetime = self.lifetime_point_duration(relation).await?;
        if lifetime.is_some() && valid_at.is_some_and(|valid| valid != self.held.present.system_time) {
            return Err(lifetime_read_unavailable());
        }
        let valid_at = if lifetime.is_some() { Some(self.held.present.system_time) } else { valid_at };
        let valid = valid_at.map(rtdb_types::Interval::at).transpose()?;
        let guard = self.held.relation_release_guard_for([relation], true)?;
        let context = Arc::clone(&self.held.context).with_owned_read_guard(guard);
        context.check_cancelled()?;
        if relation.is_world_catalog() {
            rtdb_query::open_owned_point(context, &self.held.owner, relation, id, valid, None).await
        } else {
            rtdb_query::open_owned_assertion_point(context, &self.held.owner, relation, id, valid, lifetime.is_some()).await
        }
    }

    /// The declaration is immutable and present on the same held cut as
    /// its private relation fence.
    pub async fn lifetime_point_duration(&self, relation: &rtdb_types::OwnedRelation) -> Result<Option<i64>> {
        Ok(self.lifetime_point_policy(relation).await?.map(|floor| floor.duration))
    }

    pub async fn lifetime_point_policy(
        &self, relation: &rtdb_types::OwnedRelation,
    ) -> Result<Option<rtdb_fold::OwnedLifetimeFloor>> {
        self.held.require_live_root_scope(relation)?;
        self.held.admit_access().await?;
        let database = self.held.retained_root_context().catalog.database(&self.held.database)?;
        let [snapshot] = database.partitions() else { return Err(lifetime_read_unavailable()); };
        let root = relation.root_relation();
        let marker = root.as_ref().unwrap_or(relation).lifetime_table(&self.held.owner);
        if !snapshot.contains_table(&marker) {
            return Ok(None);
        }
        if self.held.historical.is_some() || root.is_some() {
            return Err(lifetime_read_unavailable());
        }
        let schema = rtdb_query::read_owned_relation_schema(Arc::clone(&self.held.context), &self.held.owner, relation)
            .await?.and_then(|(schema, _)| schema.lifetime_micros())
            .ok_or_else(lifetime_read_unavailable)?;
        let floor = rtdb_query::read_owned_lifetime_floor(Arc::clone(&self.held.context), &self.held.owner, relation).await?;
        floor.admit_recorded_present(self.held.present.system_time)?;
        floor.check(schema, self.held.present.system_time)?;
        Ok(Some(floor))
    }

    /// Nominate one exact, already expired identity from a placed live hold.
    /// This authenticates discovery only. Replay retention authorizes removal.
    pub async fn nominate_expired_identity(
        &self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        scope: rtdb_format::PlacedAttemptScope,
    ) -> Result<(String, Timestamp, Timestamp)> {
        self.held.require_unscoped_root()?;
        self.held.admit_read().await?;
        if self.held.witness_scope != Some(scope) || !relation.is_root_data() || self.held.node.now() >= self.held.witness_until {
            return Err(lifetime_read_unavailable());
        }
        let database = self.held.node.attached_database(&self.held.database, Some(&self.held.attachment))?;
        let AwaitAuthority::Live { codec, .. } = &database.await_authority else {
            return Err(lifetime_read_unavailable());
        };
        if codec.scope() != scope { return Err(lifetime_read_unavailable()); }

        let floor = self.lifetime_point_policy(relation).await?.ok_or_else(lifetime_read_unavailable)?;
        let guard = self.held.relation_release_guard_for([relation], true)?;
        let context = Arc::clone(&self.held.context).with_owned_read_guard(guard);
        let mut cursor = rtdb_query::open_owned_point(
            Arc::clone(&context), &self.held.owner, relation, id,
            Some(rtdb_types::Interval::ALL), Some(&["_id", "_system_from"]),
        ).await?.ok_or_else(lifetime_read_unavailable)?;
        let mut created = None;
        while let Some(batch) = cursor.next_batch().await? {
            for row in 0..batch.batch().num_rows() {
                if created.is_some() { return Err(lifetime_read_unavailable()); }
                created = Some(rtdb_query::owned_row_revision(batch.batch(), row, id, &context.memory)?);
            }
        }
        let created = created.ok_or_else(lifetime_read_unavailable)?;
        let expiry = Timestamp(created.0.checked_add(floor.duration).ok_or_else(lifetime_read_unavailable)?);
        if expiry > self.held.present.system_time { return Err(lifetime_read_unavailable()); }

        let mut nomination = Vec::with_capacity(73);
        nomination.push(0xe1);
        nomination.extend_from_slice(&expiry_nomination_digest(scope, &self.held.owner, relation, id));
        for coordinate in [created.0, expiry.0, self.held.present.tx_id.0, self.held.present.system_time.0, self.held.witness_until.0] {
            nomination.extend_from_slice(&coordinate.to_be_bytes());
        }
        context.check_cancelled()?;
        if self.held.node.now() >= self.held.witness_until { return Err(lifetime_read_unavailable()); }
        Ok((format!("rtdblife1.{}", codec.seal(&nomination)?), created, expiry))
    }

    pub(super) async fn resolve_expiry_nomination(
        &self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId, nomination: &str,
        scope: rtdb_format::PlacedAttemptScope, deadline: Timestamp,
    ) -> Result<(Timestamp, Timestamp)> {
        self.held.require_unscoped_root()?;
        self.held.admit_read().await?;
        let now = self.held.node.now();
        if self.held.historical.is_some() || self.held.witness_scope != Some(scope) || !relation.is_root_data()
            || deadline <= now || deadline > self.held.witness_until
        {
            return Err(lifetime_read_unavailable());
        }
        let token = nomination.strip_prefix("rtdblife1.").filter(|token| !token.is_empty() && token.len() <= 192)
            .ok_or_else(lifetime_read_unavailable)?;
        let database = self.held.node.attached_database(&self.held.database, Some(&self.held.attachment))?;
        let AwaitAuthority::Live { codec, .. } = &database.await_authority else {
            return Err(lifetime_read_unavailable());
        };
        if codec.scope() != scope { return Err(lifetime_read_unavailable()); }
        let decoded = codec.open(token).map_err(|_| lifetime_read_unavailable())?;
        let bytes: &[u8; 73] = decoded.as_slice().try_into().map_err(|_| lifetime_read_unavailable())?;
        let coordinate = |index: usize| i64::from_be_bytes(bytes[index..index + 8].try_into().expect("fixed nomination coordinate"));
        let created = Timestamp(coordinate(33));
        let expiry = Timestamp(coordinate(41));
        if bytes[0] != 0xe1 || bytes[1..33] != expiry_nomination_digest(scope, &self.held.owner, relation, id)
            || coordinate(49) != self.held.present.tx_id.0 || coordinate(57) != self.held.present.system_time.0
            || coordinate(65) != self.held.witness_until.0 || expiry > self.held.present.system_time
        {
            return Err(lifetime_read_unavailable());
        }
        let floor = self.lifetime_point_policy(relation).await?.ok_or_else(lifetime_read_unavailable)?;
        if created.0.checked_add(floor.duration) != Some(expiry.0) {
            return Err(lifetime_read_unavailable());
        }
        self.held.check_live_point_relation(relation)?;
        Ok((created, expiry))
    }

    /// Reads a business-valid point at an earlier system time certified by its log.
    pub async fn open_historical_point(
        &self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        system: Timestamp, valid: Timestamp,
    ) -> Result<Option<QueryCursor>> {
        self.held.admit_read().await?;
        let _ = self.held.certify_historical_cut(relation, system).await?;
        self.held.check_point_purge_floor(relation, id, system).await?;
        self.held.check()?;
        let valid = rtdb_types::Interval::new(valid, valid.next()?)?;
        rtdb_query::open_owned_point_at_system(self.held.relation_context(relation)?, &self.held.owner, relation, id, valid, system).await
    }

    pub async fn open_historical_position_point(
        &self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        system: Timestamp, valid: Timestamp, mask: (TransactionKey, u32),
    ) -> Result<Option<QueryCursor>> {
        let context = self.position_read_context(relation, id, system, mask.0.system_time).await?;
        let valid = rtdb_types::Interval::new(valid, valid.next()?)?;
        rtdb_query::open_owned_point_with_position_mask(context, &self.held.owner, relation, id, valid, system, mask).await
    }

    pub async fn open_historical_position_valid_during(
        &self,
        relation: &'a rtdb_types::OwnedRelation,
        id: &rtdb_types::EntityId,
        valid: rtdb_types::Interval,
        system: Timestamp,
        mask: (TransactionKey, u32),
    ) -> Result<OwnedValidHistory<'a>> {
        let context = self.position_read_context(relation, id, system, mask.0.system_time).await?;
        let cursor = rtdb_query::open_owned_valid_during_with_position_mask(
            context, &self.held.owner, relation, id, valid, system, mask,
        ).await?;
        self.held.check_relation(relation)?;
        Ok(OwnedValidHistory {
            held: self.held, relation, cursor, at_head: false, region: None, complete: false, failed: false,
        })
    }

    pub(super) async fn position_read_context(
        &self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        system: Timestamp, commit: Timestamp,
    ) -> Result<Arc<QueryContext>> {
        self.held.admit_read().await?;
        self.held.require_scoped_relation(relation)?;
        if !relation.is_root_data() || system.max(commit) > self.held.present.system_time {
            return Err(historical_owned_read::unavailable());
        }
        let context = self.held.relation_context(relation)?;
        if rtdb_query::read_owned_relation_schema(Arc::clone(&context), &self.held.owner, relation)
            .await?.is_some_and(|(schema, _)| schema.has_opaque_columns() || schema.lifetime_micros().is_some())
        {
            return Err(historical_owned_read::unavailable());
        }
        self.held.certify_historical_cut(relation, system.min(commit)).await?;
        let purge = self.held.point_purge_guard(relation, id.into(), system.min(commit), true).await?;
        Ok(context.with_owned_read_guard(purge))
    }

    /// Reads the winning valid slices at an admitted system cut of this root hold.
    pub async fn open_valid_during_observed(
        &self,
        relation: &'a rtdb_types::OwnedRelation,
        id: &rtdb_types::EntityId,
        valid: Interval,
        system: Timestamp,
    ) -> Result<OwnedValidHistory<'a>> {
        self.open_valid_during(relation, id, valid, system, false).await
    }

    pub async fn open_valid_during_region(
        &self,
        relation: &'a rtdb_types::OwnedRelation,
        id: &rtdb_types::EntityId,
        valid: Interval,
        system: Timestamp,
    ) -> Result<OwnedValidHistory<'a>> {
        self.open_valid_during(relation, id, valid, system, true).await
    }

    async fn open_valid_during(
        &self, relation: &'a rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        valid: Interval, system: Timestamp, exact_region: bool,
    ) -> Result<OwnedValidHistory<'a>> {
        let at_head = self.held.admit_root_system(relation, system).await?;
        if !at_head {
            self.held.check_point_purge_floor(relation, id, system).await?;
        }
        let region = if at_head && exact_region {
            self.held.entity_region_witness(relation, id, valid).await?
        } else {
            None
        };
        let cursor = rtdb_query::open_owned_valid_during_at(
            self.held.relation_context(relation)?, &self.held.owner, relation, id, valid, system,
        ).await?;
        self.held.check_relation(relation)?;
        Ok(OwnedValidHistory {
            held: self.held, relation, cursor, at_head, region, complete: false, failed: false,
        })
    }
}

fn expiry_nomination_digest(
    scope: rtdb_format::PlacedAttemptScope, owner: &str,
    relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut integer = [0; 8];
    let id = EntityIdRef::from(id);
    let (tag, payload) = id.handle_parts(&mut integer);
    let mut digest = Sha256::new();
    digest.update(b"rtdb.expiry-nomination.v1\0");
    digest.update(scope.encode());
    for input in [owner.as_bytes(), relation.name().as_bytes()] {
        digest.update((input.len() as u64).to_be_bytes());
        digest.update(input);
    }
    digest.update(((payload.len() + 1) as u64).to_be_bytes());
    digest.update([tag]);
    digest.update(payload);
    digest.finalize().into()
}

#[cfg(test)]
#[test]
fn expiry_nomination_v1_hashes_the_complete_handle_as_one_field() {
    use rtdb_types::EntityId;
    use sha2::{Digest, Sha256};

    let scope = rtdb_format::PlacedAttemptScope::new("expiry-history", 17).unwrap();
    let relation = rtdb_types::OwnedRelation::new("facts").unwrap();
    let owner = "expiry-owner";
    for id in [
        EntityId::String("event/λ".into()),
        EntityId::Keyword(rtdb_types::Keyword::from_name("event/λ")),
        EntityId::Integer(i64::MIN),
        EntityId::Integer(i64::MAX),
        EntityId::Uuid([42; 16]),
        EntityId::Binary(vec![0, 255, 0, 1]),
        EntityId::Binary(vec![]),
    ] {
        let mut frame = b"rtdb.expiry-nomination.v1\0".to_vec();
        frame.extend_from_slice(&scope.encode());
        for field in [owner.as_bytes(), relation.name().as_bytes(), &id.handle_bytes()] {
            frame.extend_from_slice(&(field.len() as u64).to_be_bytes());
            frame.extend_from_slice(field);
        }
        let expected: [u8; 32] = Sha256::digest(frame).into();
        assert_eq!(expiry_nomination_digest(scope, owner, &relation, &id), expected, "{id:?}");
    }
}
