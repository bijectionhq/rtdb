use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use rtdb_value::schema::{Framed, Schema, SchemaId};
use rtdb_history::{Register, Section};
use rtdb_value::{
    error::{Anomaly, Result},
    id::{Iid, TableRef},
};
use serde::{Deserialize, Serialize};

use crate::{
    CredentialRef, Cursor, DecodeEnvironment, Frontier, FrontierFixed, HaltedReason, MapperSpec,
    OwnedBinding, OwnedBindingState, PendingRelease, RefusalPolicy, SourceBinding, SourceKindId,
    UpstreamId, UpstreamLease, position::incomparable_upstream, proto, schemas,
};

pub const SOURCE_SECTION_FAMILY: &str = schemas::SOURCE_SECTION_NAME;
pub const SOURCE_SNAPSHOT_FAMILY: &str = schemas::SOURCE_SNAPSHOT_NAME;

/// One erase of the lineage chain: its issuer and the version of its erase transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EraseRef {
    pub issuer: [u8; 16],
    pub position: u64,
}

/// An entity a stream-phase put ingested after the erases that had removed it: a snapshot that
/// reads it again keeps it against those erases.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Reinstated {
    pub table: TableRef,
    pub iid: Iid,
    pub erases: Vec<EraseRef>,
}

/// Context passed when folding a [`SourceSection`] into [`SourceRegister`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceFoldContext {
    pub database_id: [u8; 16],
    pub record_position: u64,
}

/// Source-family sections carried in `rtdb-history::Entry` (Pass F §2, §8, X7, X7-o, X7-k, X7-r).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceSection {
    Bind {
        kind: SourceKindId,
        settings: Vec<u8>,
        credential: CredentialRef,
        decode_env: DecodeEnvironment,
        mapper: MapperSpec,
        refusal_policy: RefusalPolicy,
        /// Explicit start cursor (`None` when `from_start` is true).
        cursor: Option<Cursor>,
        /// Preserved frontier for a cursor rebind / resume (`None` for from-start).
        frontier: Option<Frontier>,
        /// Upstream identity for a cursor rebind / resume (`None` for from-start).
        upstream: Option<UpstreamId>,
        /// True for a fresh from-start bind or M9 restart (mints a new lease generation and
        /// fixes a new frontier on first open); false for a cursor rebind or `resume`.
        from_start: bool,
    },
    Advance {
        bound_at: u64,
        end: Cursor,
        frontier_fixed: Option<FrontierFixed>,
        reinstated: Vec<Reinstated>,
    },
    Halt {
        bound_at: u64,
        reason: HaltedReason,
    },
    Unbind,
    LeaseReleased {
        generation: u64,
    },
    Rewind,
    ForkInherit,
}

impl Schema for SourceSection {
    const NAME: &'static str = schemas::SOURCE_SECTION_NAME;
    const ID: SchemaId = schemas::SOURCE_SECTION_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let mut payload = Vec::new();
        ciborium::into_writer(self, &mut payload).map_err(|e| {
            Anomaly::from_code(crate::errors::ENCODE, format!("Failed to encode SourceSection: {e}"))
        })?;
        Ok(proto::SourceSectionEnvelope {
            payload: Some(payload),
        }
        .encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let env = proto::SourceSectionEnvelope::decode(bytes).map_err(|e| {
            Anomaly::from_code(crate::errors::SOURCE_ENCODING, format!("Invalid SourceSection envelope: {e}"))
        })?;
        let payload = env.payload.ok_or_else(|| {
            Anomaly::from_code(crate::errors::SOURCE_ENCODING, "Missing SourceSection payload")
        })?;
        ciborium::from_reader(payload.as_slice()).map_err(|e| {
            Anomaly::from_code(crate::errors::SOURCE_ENCODING, format!("Invalid SourceSection CBOR: {e}"))
        })
    }
}

/// Passive source register composed into Pass B's host tuple `R` (Pass F §2, §3.1, X7, X7-k, X7-r).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRegister {
    pub binding: Option<SourceBinding>,
    pub cursor: Option<Cursor>,
    /// Furthest cursor read per [`UpstreamId`]; never lowers across rebinds or unbinds (D2).
    pub replay_below: BTreeMap<UpstreamId, Cursor>,
    /// Entities reinstated by a stream-phase put after an erase.
    pub reinstated: BTreeMap<(TableRef, Iid), BTreeSet<EraseRef>>,
    /// Highest lease generation minted in this database; strictly monotonic and outlives unbind
    /// and `LeaseReleased` (cross-pass X7-k). Reset to 0 in a fork child.
    pub lease_generation_high_water: u64,
    /// Superseded upstream leases awaiting release by Pass C's `DueRunner`, keyed by their own
    /// `lease.generation` (cross-pass X7-o, X7-c, X7-k, X7-r).
    pub pending_releases: BTreeMap<u64, PendingRelease>,
}

impl Schema for SourceRegister {
    const NAME: &'static str = schemas::SOURCE_SNAPSHOT_NAME;
    const ID: SchemaId = schemas::SOURCE_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let mut payload = Vec::new();
        ciborium::into_writer(self, &mut payload).map_err(|e| {
            Anomaly::from_code(crate::errors::ENCODE, format!("Failed to encode SourceRegister: {e}"))
        })?;
        Ok(proto::SourceSnapshotEnvelope {
            payload: Some(payload),
        }
        .encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let env = proto::SourceSnapshotEnvelope::decode(bytes).map_err(|e| {
            Anomaly::from_code(crate::errors::SOURCE_ENCODING, format!("Invalid SourceRegister envelope: {e}"))
        })?;
        let payload = env.payload.ok_or_else(|| {
            Anomaly::from_code(crate::errors::SOURCE_ENCODING, "Missing SourceRegister payload")
        })?;
        ciborium::from_reader(payload.as_slice()).map_err(|e| {
            Anomaly::from_code(crate::errors::SOURCE_ENCODING, format!("Invalid SourceRegister CBOR: {e}"))
        })
    }
}

impl SourceRegister {
    pub fn running_binding(&self, own: [u8; 16]) -> Option<&OwnedBinding> {
        self.binding.as_ref()?.as_running(own)
    }

    pub fn replay_below_for(&self, upstream: &UpstreamId) -> Option<&Cursor> {
        self.replay_below.get(upstream)
    }

    pub fn reinstated_for(&self, table: &TableRef, iid: Iid) -> Option<&BTreeSet<EraseRef>> {
        self.reinstated.get(&(table.clone(), iid))
    }

    /// Returns the final binding's lease release for `Ended(Dropped)` derivation (X7-r).
    pub fn final_lease_release(&self) -> Option<PendingRelease> {
        self.binding.as_ref().and_then(SourceBinding::release)
    }

    /// Pure fork-child projection (Pass F M24, X7-k):
    /// - Maps every owned state to `Inherited` (no settings, credential, or lease).
    /// - Clears `pending_releases` (stays parent's obligation).
    /// - Resets `lease_generation_high_water` to 0 (child slots derive from its own database id).
    /// - Preserves `replay_below` and `reinstated` so the child's own bind still filters erases.
    pub fn fork_for_child(&self) -> Self {
        let binding = match &self.binding {
            Some(SourceBinding::Owned(owned)) => Some(SourceBinding::Inherited {
                owner: owned.owner,
                cursor: self.cursor.clone(),
                frontier: owned.frontier.clone(),
                upstream: owned.upstream.clone(),
            }),
            Some(inherited @ SourceBinding::Inherited { .. }) => Some(inherited.clone()),
            None => None,
        };
        let mut replay_below = self.replay_below.clone();
        if let Some(cur) = &self.cursor {
            merge_replay_below(&mut replay_below, cur);
        }
        Self {
            binding,
            cursor: self.cursor.clone(),
            replay_below,
            reinstated: self.reinstated.clone(),
            lease_generation_high_water: 0,
            pending_releases: BTreeMap::new(),
        }
    }

    /// Pure section fold rule owned by Pass F.
    pub fn apply_section(&self, section: &SourceSection, ctx: SourceFoldContext) -> Result<Self> {
        let mut next = self.clone();
        match section {
            SourceSection::Bind {
                kind,
                settings,
                credential,
                decode_env,
                mapper,
                refusal_policy,
                cursor,
                frontier,
                upstream,
                from_start,
            } => {
                decode_env.validate()?;
                if *from_start && (cursor.is_some() || frontier.is_some() || upstream.is_some()) {
                    return Err(Anomaly::from_code(crate::errors::SOURCE_MISCONFIGURED, "From-start bind carries no cursor, frontier, or upstream identity"));
                }

                // Retire any current cursor into per-upstream replay_below.
                next.retire_current_cursor();

                // Determine whether this is a cursor rebind / resume preserving the existing
                // lease, frontier, and upstream identity (M8, M20), or a new lease generation.
                let previous_owned = next.binding.as_ref().and_then(SourceBinding::as_owned).cloned();
                let keep_existing_lease = !*from_start
                    && previous_owned.as_ref().is_some_and(|prev| {
                        prev.owner == ctx.database_id
                            && prev.kind == *kind
                            && match (&prev.upstream, upstream, cursor) {
                                (Some(prev_up), Some(new_up), _) => prev_up == new_up,
                                (Some(prev_up), None, Some(cur)) => prev_up == &cur.upstream,
                                (Some(_), None, None) => true,
                                _ => false,
                            }
                    });

                let (lease, next_frontier, next_upstream) = if keep_existing_lease {
                    let prev = previous_owned.expect("checked above");
                    (
                        prev.lease,
                        frontier.clone().or(prev.frontier),
                        upstream.clone().or(prev.upstream),
                    )
                } else {
                    // Supersede previous binding's lease, if any (X7-o, X7-k, X7-r).
                    if let Some(pending) = next.binding.as_ref().and_then(SourceBinding::release) {
                        next.pending_releases.insert(pending.lease.generation, pending);
                    }
                    let lease = if kind.has_lease() {
                        next.lease_generation_high_water = next
                            .lease_generation_high_water
                            .checked_add(1)
                            .ok_or_else(|| {
                                Anomaly::from_code(crate::errors::SOURCE_LEASE, "Lease generation overflow")
                            })?;
                        Some(UpstreamLease::postgres_slot(
                            ctx.database_id,
                            next.lease_generation_high_water,
                        ))
                    } else {
                        None
                    };
                    let resolved_upstream = upstream
                        .clone()
                        .or_else(|| cursor.as_ref().map(|c| c.upstream.clone()));
                    (lease, frontier.clone(), resolved_upstream)
                };

                if let (Some(cur), Some(up)) = (cursor, &next_upstream)
                    && &cur.upstream != up
                {
                    return Err(incomparable_upstream(up, &cur.upstream));
                }

                next.binding = Some(SourceBinding::Owned(OwnedBinding {
                    owner: ctx.database_id,
                    kind: *kind,
                    settings: settings.clone(),
                    credential: credential.clone(),
                    bound_at: ctx.record_position,
                    decode_env: decode_env.clone(),
                    mapper: mapper.clone(),
                    refusal_policy: *refusal_policy,
                    lease,
                    frontier: next_frontier,
                    upstream: next_upstream,
                    state: OwnedBindingState::Running,
                }));
                next.cursor = cursor.clone();
            }

            SourceSection::Advance {
                bound_at,
                end,
                frontier_fixed,
                reinstated,
            } => {
                let Some(SourceBinding::Owned(binding)) = next.binding.as_mut() else {
                    return Err(not_running());
                };
                if binding.owner != ctx.database_id || binding.state != OwnedBindingState::Running {
                    return Err(not_running());
                }
                if binding.bound_at != *bound_at {
                    return Err(rebound());
                }
                if let Some(ff) = frontier_fixed {
                    if binding.frontier.is_some() {
                        return Err(Anomaly::from_code(crate::errors::SOURCE_FRONTIER, "Frontier is already fixed for this binding"));
                    }
                    if ff.upstream != end.upstream {
                        return Err(incomparable_upstream(&ff.upstream, &end.upstream));
                    }
                    binding.frontier = Some(ff.frontier.clone());
                    binding.upstream = Some(ff.upstream.clone());
                } else if let Some(up) = &binding.upstream
                    && up != &end.upstream
                {
                    return Err(incomparable_upstream(up, &end.upstream));
                } else if binding.upstream.is_none() {
                    return Err(Anomaly::from_code(crate::errors::SOURCE_FRONTIER, "Cannot advance a from-start binding before its frontier is fixed"));
                }

                next.cursor = Some(match &next.cursor {
                    Some(cur) => cur.advanced_by(end)?,
                    None => end.clone(),
                });
                for Reinstated { table, iid, erases } in reinstated {
                    next.reinstated
                        .entry((table.clone(), *iid))
                        .or_default()
                        .extend(erases.iter().copied());
                }
            }

            SourceSection::Halt { bound_at, reason } => {
                let Some(SourceBinding::Owned(binding)) = next.binding.as_mut() else {
                    return Err(not_running());
                };
                if binding.owner != ctx.database_id {
                    return Err(not_owner());
                }
                // X12: a halt carrying a stale bound_at is refused and folds nothing.
                if binding.bound_at != *bound_at {
                    return Err(rebound());
                }
                binding.state = OwnedBindingState::Halted(reason.clone());
            }

            SourceSection::Unbind => {
                let Some(SourceBinding::Owned(binding)) = &next.binding else {
                    return Err(not_owner());
                };
                if binding.owner != ctx.database_id {
                    return Err(not_owner());
                }
                if let Some(pending) = next.binding.as_ref().and_then(SourceBinding::release) {
                    next.pending_releases.insert(pending.lease.generation, pending);
                }
                next.retire_current_cursor();
                next.binding = None;
            }

            SourceSection::LeaseReleased { generation } => {
                // X7-k: folds nothing if generation is not pending; high-water is never lowered.
                next.pending_releases.remove(generation);
            }

            SourceSection::Rewind => {
                if let Some(SourceBinding::Owned(binding)) = next.binding.as_mut() {
                    binding.state = OwnedBindingState::Rewound;
                }
            }

            SourceSection::ForkInherit => {
                next = next.fork_for_child();
            }
        }
        Ok(next)
    }

    fn retire_current_cursor(&mut self) {
        if let Some(cur) = self.cursor.take() {
            merge_replay_below(&mut self.replay_below, &cur);
        }
    }
}

fn merge_replay_below(replay_below: &mut BTreeMap<UpstreamId, Cursor>, cursor: &Cursor) {
    match replay_below.get(&cursor.upstream) {
        Some(existing) => {
            if let Ok(merged) = existing.advanced_by(cursor) {
                replay_below.insert(cursor.upstream.clone(), merged);
            }
        }
        None => {
            replay_below.insert(cursor.upstream.clone(), cursor.clone());
        }
    }
}

impl Register<SourceFoldContext> for SourceRegister {
    const FAMILIES: &'static [&'static str] = &[SOURCE_SECTION_FAMILY];
    const SNAPSHOT: &'static str = SOURCE_SNAPSHOT_FAMILY;

    fn fold(&self, section: &Section, context: &SourceFoldContext) -> Result<Self> {
        let decoded: SourceSection = section.decode()?;
        self.apply_section(&decoded, *context)
    }

    fn snapshot(&self, _context: &SourceFoldContext) -> Result<Section> {
        Ok(Framed::encode(self)?.into_untyped())
    }

    fn restore(snapshot: &Section, _context: &SourceFoldContext) -> Result<Self> {
        snapshot.decode()
    }
}

pub fn rebound() -> Anomaly {
    Anomaly::from_code(crate::errors::SOURCE_REBOUND, "The source was bound again after the batch or halt was prepared")
}

pub fn not_running() -> Anomaly {
    Anomaly::from_code(crate::errors::SOURCE_NOT_RUNNING, "The database runs no external source")
}

pub fn not_owner() -> Anomaly {
    Anomaly::from_code(crate::errors::SOURCE_NOT_OWNER, "Only the database that bound the source may change it")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Evidence, EvidenceDetail, Lane, LaneCursor, Mark, PgSite};

    const DB: [u8; 16] = [7; 16];

    fn ctx(pos: u64) -> SourceFoldContext {
        SourceFoldContext {
            database_id: DB,
            record_position: pos,
        }
    }

    fn pg_bind(cred: &str, from_start: bool, cursor: Option<Cursor>, frontier: Option<Frontier>, upstream: Option<UpstreamId>) -> SourceSection {
        SourceSection::Bind {
            kind: SourceKindId::Postgres,
            settings: vec![1, 2],
            credential: CredentialRef::new(cred).unwrap(),
            decode_env: DecodeEnvironment::default(),
            mapper: MapperSpec::mirror(vec![]),
            refusal_policy: RefusalPolicy::Halt,
            cursor,
            frontier,
            upstream,
            from_start,
        }
    }

    #[test]
    fn parked_probe_demand_uses_the_owned_running_binding_and_committed_cursor() {
        use crate::SourceDemand;

        let register = SourceRegister::default().apply_section(&pg_bind("c", true, None, None, None), ctx(10)).unwrap();
        let opening = SourceDemand::from_register(&register, DB).unwrap();
        assert_eq!(opening.binding().bound_at, 10);
        assert_eq!(opening.cursor(), None);
        assert!(SourceDemand::from_register(&register, [8; 16]).is_none());
        assert!(SourceDemand::from_register(&register.fork_for_child(), DB).is_none());

        let upstream = UpstreamId::postgres("system", "db").unwrap();
        let end = Cursor::single(upstream.clone(), LaneCursor::Through(Mark::stream(50)));
        let advanced = register.apply_section(&SourceSection::Advance {
            bound_at: 10,
            end: end.clone(),
            frontier_fixed: Some(FrontierFixed::new(upstream.clone(), Frontier::postgres(upstream, 50).unwrap()).unwrap()),
            reinstated: Vec::new(),
        }, ctx(11)).unwrap();
        let demand = SourceDemand::from_register(&advanced, DB).unwrap();
        assert_eq!(demand.binding().bound_at, 10);
        assert_eq!(demand.cursor(), Some(&end));
        let mut encoded = Vec::new();
        ciborium::into_writer(&demand, &mut encoded).unwrap();
        let restored: SourceDemand = ciborium::from_reader(encoded.as_slice()).unwrap();
        assert_eq!(restored, demand);
        let rewound = advanced.apply_section(&SourceSection::Rewind, ctx(12)).unwrap();
        assert!(SourceDemand::from_register(&rewound, DB).is_none());
    }

    #[test]
    fn from_start_bind_mints_monotonic_generations_and_supersedes_into_pending_releases() {
        let reg = SourceRegister::default();
        let reg = reg.apply_section(&pg_bind("cred-1", true, None, None, None), ctx(10)).unwrap();
        assert_eq!(reg.lease_generation_high_water, 1);
        let b1 = reg.running_binding(DB).unwrap();
        assert_eq!(b1.bound_at, 10);
        assert_eq!(b1.lease.as_ref().unwrap().generation, 1);
        assert!(reg.pending_releases.is_empty());

        // Fix frontier atomically with first batch.
        let up = UpstreamId::postgres("sys-1", "app").unwrap();
        let frontier = Frontier::postgres(up.clone(), 500).unwrap();
        let ff = FrontierFixed::new(up.clone(), frontier.clone()).unwrap();
        let reg = reg
            .apply_section(
                &SourceSection::Advance {
                    bound_at: 10,
                    end: Cursor::single(up.clone(), LaneCursor::Through(Mark::snapshot(500, 0))),
                    frontier_fixed: Some(ff),
                    reinstated: vec![],
                },
                ctx(11),
            )
            .unwrap();
        assert_eq!(reg.running_binding(DB).unwrap().frontier.as_ref(), Some(&frontier));

        // Replacing from-start bind with a new credential supersedes gen 1 with cred-1!
        let reg = reg.apply_section(&pg_bind("cred-2", true, None, None, None), ctx(20)).unwrap();
        assert_eq!(reg.lease_generation_high_water, 2);
        assert_eq!(reg.running_binding(DB).unwrap().lease.as_ref().unwrap().generation, 2);
        let pending = reg.pending_releases.get(&1).unwrap();
        assert_eq!(pending.credential.key_home_name(), "cred-1");
        assert_eq!(pending.kind, SourceKindId::Postgres);

        // LeaseReleased removes gen 1; high-water stays 2; releasing unknown gen folds nothing.
        let reg = reg.apply_section(&SourceSection::LeaseReleased { generation: 1 }, ctx(21)).unwrap();
        assert!(reg.pending_releases.is_empty());
        assert_eq!(reg.lease_generation_high_water, 2);
        let reg = reg.apply_section(&SourceSection::LeaseReleased { generation: 99 }, ctx(22)).unwrap();
        assert!(reg.pending_releases.is_empty());

        // Unbind supersedes gen 2 and keeps high-water 2 so next bind mints 3.
        let reg = reg.apply_section(&SourceSection::Unbind, ctx(30)).unwrap();
        assert!(reg.binding.is_none());
        assert_eq!(reg.pending_releases.get(&2).unwrap().credential.key_home_name(), "cred-2");
        let reg = reg.apply_section(&pg_bind("cred-3", true, None, None, None), ctx(31)).unwrap();
        assert_eq!(reg.lease_generation_high_water, 3);
        assert_eq!(reg.running_binding(DB).unwrap().lease.as_ref().unwrap().generation, 3);
    }

    #[test]
    fn halt_and_resume_keep_lease_generation_and_reject_stale_bound_at() {
        let up = UpstreamId::postgres("sys-1", "app").unwrap();
        let frontier = Frontier::postgres(up.clone(), 100).unwrap();
        let ff = FrontierFixed::new(up.clone(), frontier.clone()).unwrap();
        let reg = SourceRegister::default()
            .apply_section(&pg_bind("cred-1", true, None, None, None), ctx(1))
            .unwrap()
            .apply_section(
                &SourceSection::Advance {
                    bound_at: 1,
                    end: Cursor::single(up.clone(), LaneCursor::Through(Mark::stream(120))),
                    frontier_fixed: Some(ff),
                    reinstated: vec![],
                },
                ctx(2),
            )
            .unwrap();

        let reason = HaltedReason::Unauthorized(Evidence::pg(
            PgSite::ReplicationStream,
            EvidenceDetail::sqlstate("42501").unwrap(),
        ));
        // Stale bound_at halt folds nothing.
        assert_eq!(
            reg.apply_section(&SourceSection::Halt { bound_at: 999, reason: reason.clone() }, ctx(3))
                .unwrap_err()
                .code.name,
            "rtdb/source-rebound"
        );
        let halted = reg
            .apply_section(&SourceSection::Halt { bound_at: 1, reason: reason.clone() }, ctx(3))
            .unwrap();
        assert!(halted.running_binding(DB).is_none());

        // Resume = cursor rebind on same upstream keeps generation 1, frontier, and upstream!
        let cur = halted.cursor.clone();
        let resumed = halted
            .apply_section(&pg_bind("cred-1", false, cur, None, Some(up.clone())), ctx(4))
            .unwrap();
        assert_eq!(resumed.lease_generation_high_water, 1);
        assert!(resumed.pending_releases.is_empty());
        let running = resumed.running_binding(DB).unwrap();
        assert_eq!(running.bound_at, 4);
        assert_eq!(running.lease.as_ref().unwrap().generation, 1);
        assert_eq!(running.frontier.as_ref(), Some(&frontier));
        assert_eq!(running.upstream.as_ref(), Some(&up));
    }

    #[test]
    fn fork_maps_to_inherited_with_no_pending_releases_and_empty_high_water() {
        let up = UpstreamId::postgres("sys-1", "app").unwrap();
        let frontier = Frontier::postgres(up.clone(), 50).unwrap();
        let ff = FrontierFixed::new(up.clone(), frontier).unwrap();
        let parent = SourceRegister::default()
            .apply_section(&pg_bind("cred-1", true, None, None, None), ctx(1))
            .unwrap()
            .apply_section(
                &SourceSection::Advance {
                    bound_at: 1,
                    end: Cursor::single(up.clone(), LaneCursor::Through(Mark::stream(60))),
                    frontier_fixed: Some(ff),
                    reinstated: vec![],
                },
                ctx(2),
            )
            .unwrap()
            .apply_section(&pg_bind("cred-2", true, None, None, None), ctx(3))
            .unwrap();
        assert_eq!(parent.pending_releases.len(), 1);
        assert_eq!(parent.lease_generation_high_water, 2);

        let child = parent.fork_for_child();
        assert!(matches!(child.binding, Some(SourceBinding::Inherited { .. })));
        assert!(child.final_lease_release().is_none());
        assert!(child.pending_releases.is_empty());
        assert_eq!(child.lease_generation_high_water, 0);
        assert_eq!(child.replay_below_for(&up).unwrap().lane(Lane::Single), LaneCursor::Through(Mark::stream(60)));
    }

    #[test]
    fn register_snapshot_and_section_framing_round_trip() {
        let reg = SourceRegister::default();
        let section = Framed::encode(&pg_bind("cred-1", true, None, None, None))
            .unwrap()
            .into_untyped();
        let folded = reg.fold(&section, &ctx(5)).unwrap();
        let snap = folded.snapshot(&ctx(5)).unwrap();
        let restored = SourceRegister::restore(&snap, &ctx(5)).unwrap();
        assert_eq!(restored, folded);
    }
}
