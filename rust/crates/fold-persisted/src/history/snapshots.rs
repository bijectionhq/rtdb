//! One protobuf snapshot section per installed index register (Pass B §3.4): the head witness, lineage, definitions,
//! retention, erasure and catalog registers each encode and decode their own state, refusing any absent required field.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_catalog::{ForkCap, publish::ForkEdge};
use prost::Message;
use rtdb_keys::names::LineageId;
use rtdb_fold_core::ancestry::Ancestor;
use rtdb_value::schema::{Schema, SchemaId};
use rtdb_history::lineage::{fork_pins::{ForkPins, PinnedRoot}, restore::RestoreScopeChange};
use rtdb_value::{
    coord::{Cut as Basis, Lsn, SpaceId, TimedCut, Version},
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType, TimeUnit},
    ordered::{OrderedSet, StructFields},
    timestamp::Timestamp,
};

use crate::{
    meta::{BranchTable, Carried, CountRange, Defined, GroupedCount, HistoryAccess, IndexDefinition, Map},
    proto,
    schemas::{
        CATALOG_HEAD_SNAPSHOT_ID, CATALOG_HEAD_SNAPSHOT_NAME, DEFINITIONS_SNAPSHOT_ID,
        DEFINITIONS_SNAPSHOT_NAME, ERASURE_SNAPSHOT_ID, ERASURE_SNAPSHOT_NAME, HEAD_CUT_SNAPSHOT_ID,
        HEAD_CUT_SNAPSHOT_NAME, HEAD_WITNESS_SNAPSHOT_ID, HEAD_WITNESS_SNAPSHOT_NAME,
        LINEAGE_SNAPSHOT_ID, LINEAGE_SNAPSHOT_NAME, RETENTION_SNAPSHOT_ID, RETENTION_SNAPSHOT_NAME,
    },
    scoped_hold::{PublicationAddress, ScopedHold},
    sections::{FlushCut, Punctured, RootPublish, catalog::head_wire},
};
use rtdb_value::labels::Visibility;

use rtdb_history::history_pin::HistoryPinState;

use super::erasure::{Due, Observation, OPEN_ERASURES};
use super::lineage::EvictedRestore;
use super::{DeclaredSchema, Definitions, Erasure, HeadWitness, HeldScope, Lineage, Restore, Retention, TableSchema};

/// The cut of an index head: the last transaction it folded. A root image records it beside the register snapshots,
/// so the head restored from the image stands where the head that wrote it stood.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadCut(pub TimedCut, pub [u8; 32]);

impl HeadCut {
    pub(super) fn anchored(cut: TimedCut, witness: &[u8], lineage: &[u8], erasure: &[u8]) -> Self {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new_with_prefix(b"rtdb.fold/head-history/v2\0");
        digest.update(cut.basis.to_bytes());
        digest.update(cut.system_time.0.to_be_bytes());
        for section in [witness, lineage, erasure] {
            digest.update((section.len() as u64).to_be_bytes());
            digest.update(section);
        }
        Self(cut, digest.finalize().into())
    }
}

impl Schema for HeadCut {
    const NAME: &'static str = HEAD_CUT_SNAPSHOT_NAME;
    const ID: SchemaId = HEAD_CUT_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::HeadCutSnapshot {
            basis: Some(basis_entry(self.0.basis)), system_time: Some(self.0.system_time.0),
            history_digest: Some(self.1.to_vec()),
        }.encode_to_vec())
    }

    /// Refuses any absent field.
    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::HeadCutSnapshot::decode(bytes).map_err(malformed)?;
        Ok(Self(TimedCut {
            basis: basis(snapshot.basis)?,
            system_time: Timestamp(required(snapshot.system_time, "the head's system time")?),
        }, id32(snapshot.history_digest, "the head history digest")?))
    }
}

impl Schema for HeadWitness {
    const NAME: &'static str = HEAD_WITNESS_SNAPSHOT_NAME;
    const ID: SchemaId = HEAD_WITNESS_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::HeadWitnessSnapshot { witnessed_lo: self.persisted() }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::HeadWitnessSnapshot::decode(bytes).map_err(malformed)?;
        Ok(super::witness::reopened(snapshot.witnessed_lo))
    }
}

/// The catalog register of an index head: the flush cut awaiting its root, the last root published and the erase
/// punctures folded so far.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatalogHead {
    pub(crate) punctured: Vec<Punctured>,
    pub(crate) pending_flush_cut: Option<FlushCut>,
    pub(crate) last_root_publish: Option<rtdb_catalog::publish::RootPublish>,
}

impl CatalogHead {
    pub fn punctured(&self) -> &[Punctured] { &self.punctured }

    pub fn pending_flush_cut(&self) -> Option<FlushCut> { self.pending_flush_cut }

    pub fn last_root_publish(&self) -> Option<&rtdb_catalog::publish::RootPublish> { self.last_root_publish.as_ref() }

    pub(crate) fn puncture(&mut self, punctured: Punctured) { self.punctured.push(punctured); }

    pub(crate) fn flush_cut(&mut self, cut: FlushCut) { self.pending_flush_cut = Some(cut); }

    pub(crate) fn root_published(&mut self, root: RootPublish) {
        self.pending_flush_cut = None;
        self.last_root_publish = Some(root.0);
    }
}

impl Schema for CatalogHead {
    const NAME: &'static str = CATALOG_HEAD_SNAPSHOT_NAME;
    const ID: SchemaId = CATALOG_HEAD_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let punctures = self.punctured.iter().map(Punctured::encode).collect::<Result<Vec<_>>>()?;
        let root = self.last_root_publish.as_ref().map(|root| RootPublish(root.clone()).encode()).transpose()?;
        Ok(head_wire::encode(&punctures, self.pending_flush_cut, root.as_deref()))
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = head_wire::decode(bytes).ok_or_else(|| invalid("A catalog head requires canonical fields and a complete pending cut"))?;
        Ok(Self {
            punctured: snapshot.punctured.into_iter().map(Punctured::try_decode).collect::<Result<_>>()?,
            pending_flush_cut: snapshot.pending,
            last_root_publish: snapshot.last_root.map(RootPublish::try_decode).transpose()?.map(|value| value.0),
        })
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct BitemporalCapValidTime {
    #[prost(uint32, optional, tag = "1")]
    cap_index: Option<u32>,
    #[prost(sint64, optional, tag = "2")]
    valid_time: Option<i64>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct LineageSnapshotBitemporalExt {
    #[prost(message, repeated, tag = "11")]
    cap_valid_times: Vec<BitemporalCapValidTime>,
}

impl Schema for Lineage {
    const NAME: &'static str = LINEAGE_SNAPSHOT_NAME;
    const ID: SchemaId = LINEAGE_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let mut out = proto::LineageSnapshot {
            id: Some(self.id.0.to_vec()),
            edge: self.edge.map(|edge| proto::ForkEdgeEntry {
                predecessor: Some(edge.predecessor.0.to_vec()),
                through: Some(edge.through.0),
                frontier: Some(edge.frontier.0),
                evidence: Some(edge.evidence.to_vec()),
            }),
            depth: Some(self.depth),
            succeeds_loss: self.succeeds_loss.map(|lost| lost.to_vec()),
            ancestors: self.ancestors.iter().map(|ancestor| proto::AncestorEntry {
                database_id: Some(ancestor.database_id.to_vec()),
                forked_at: Some(ancestor.forked_at),
            }).collect(),
            restore_cap_count: Some(self.restore_cap_count as u64),
            caps: self.caps.iter().map(|cap| proto::ForkCapEntry {
                at: Some(cap.at),
                position: Some(cap.position),
                system_time: Some(cap.system_time.0),
            }).collect(),
            fork_pins: self.fork_pins.fork_pins().map(|(child, pin)| proto::PinnedForkEntry {
                child: Some(child.to_vec()),
                at: Some(pin.at.0),
                root: Some(pin.root.to_vec()),
            }).collect(),
            restores: self.restores.iter().map(encode_restore).collect::<Result<_>>()?,
            evicted_restore: self.evicted_restore.iter().map(|EvictedRestore { link, previous_marker }| proto::RestoreMarkEntry {
                previous_marker: *previous_marker,
                position: Some(link.cap.0),
                cap: link.cap_time.map(|time| time.0),
                at: Some(link.marker.0),
                marker_commit_micros: link.marker_commit.map(|time| time.0),
            }).collect(),
            kept_names: self.kept_names.iter().map(|(child, name)| proto::KeptNameEntry {
                child: Some(child.to_vec()),
                name: Some(name.clone()),
            }).collect(),
            inherited_undone: self.inherited_undone.iter().map(|span| proto::UndoneSpanEntry {
                cap: Some(span.cap),
                marker: Some(span.marker),
            }).collect(),
            inherited_restore: self.inherited_restore.map(|span| proto::UndoneSpanEntry { cap: Some(span.cap), marker: Some(span.marker) }),
        }.encode_to_vec();
        let mut cap_valid_times = Vec::new();
        for (index, cap) in self.caps.iter().enumerate() {
            if let Some(time) = cap.valid_time {
                let index = u32::try_from(index).map_err(|_| invalid("A lineage fork cap index exceeds u32"))?;
                cap_valid_times.push(BitemporalCapValidTime { cap_index: Some(index), valid_time: Some(time.0) });
            }
        }
        if !cap_valid_times.is_empty() {
            out.extend_from_slice(&LineageSnapshotBitemporalExt { cap_valid_times }.encode_to_vec());
        }
        Ok(out)
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::LineageSnapshot::decode(bytes).map_err(malformed)?;
        let ext = LineageSnapshotBitemporalExt::decode(bytes).map_err(malformed)?;
        let mut caps = snapshot.caps.into_iter().map(|cap| Ok(ForkCap {
            at: required(cap.at, "a fork cap's position")?,
            position: required(cap.position, "a fork cap's cut")?,
            system_time: Timestamp(required(cap.system_time, "a fork cap's time")?),
            valid_time: None,
        })).collect::<Result<Vec<_>>>()?;
        for entry in ext.cap_valid_times {
            let index = required(entry.cap_index, "a valid-time entry's fork cap index")?;
            let time = Timestamp(required(entry.valid_time, "a fork cap's valid time")?);
            let cap = caps.get_mut(index as usize).ok_or_else(|| invalid("A valid-time entry names an absent fork cap"))?;
            if cap.valid_time.replace(time).is_some() {
                return Err(invalid("A lineage snapshot sets a fork cap's valid time twice"));
            }
        }
        let restore_cap_count = usize::try_from(required(snapshot.restore_cap_count, "the restore cap count")?)
            .map_err(|_| invalid("The restore cap count exceeds the address space"))?;
        if restore_cap_count > caps.len() || caps.iter().take(restore_cap_count).any(|cap| cap.valid_time.is_some()) {
            return Err(invalid("The restore cap partition is invalid"));
        }
        let mut fork_pins = ForkPins::default();
        for pin in snapshot.fork_pins {
            let child = id16(pin.child, "a pinned fork's child")?;
            fork_pins.pin_fork(child, PinnedRoot { at: Lsn(required(pin.at, "a pinned fork's position")?), root: id32(pin.root, "a pinned fork's root")? })?;
        }
        let mut kept_names = Map::new();
        for kept in snapshot.kept_names {
            if kept_names.insert(id16(kept.child, "a kept fork")?, required(kept.name, "a kept fork's name")?).is_some() {
                return Err(invalid("A lineage snapshot names a kept fork twice"));
            }
        }
        let undone_span = |span: proto::UndoneSpanEntry| {
            let span = rtdb_history::basis::UndoneSpan {
                cap: required(span.cap, "an inherited restore's cap")?,
                marker: required(span.marker, "an inherited restore's marker")?,
            };
            if !span.valid() {
                return Err(invalid("An inherited restore's cap must precede its marker"));
            }
            Ok(span)
        };
        let inherited_undone = snapshot.inherited_undone.into_iter().map(undone_span).collect::<Result<Vec<_>>>()?;
        let inherited_restore = snapshot.inherited_restore.map(undone_span).transpose()?;
        let lineage = Self {
            id: LineageId(id16(snapshot.id, "the lineage id")?),
            edge: snapshot.edge.map(|edge| Ok::<_, Anomaly>(ForkEdge {
                predecessor: SpaceId(id32(edge.predecessor, "a fork edge's predecessor")?),
                through: Lsn(required(edge.through, "a fork edge's position")?),
                frontier: Version(required(edge.frontier, "a fork edge's version")?),
                evidence: id32(edge.evidence, "a fork edge's evidence")?,
            })).transpose()?,
            depth: required(snapshot.depth, "the fork depth")?,
            succeeds_loss: snapshot.succeeds_loss.map(|lost| id16(Some(lost), "the lost predecessor")).transpose()?,
            ancestors: snapshot.ancestors.into_iter().map(|ancestor| Ok(Ancestor {
                database_id: id16(ancestor.database_id, "an ancestor")?,
                forked_at: required(ancestor.forked_at, "an ancestor's fork position")?,
            })).collect::<Result<_>>()?,
            caps,
            restore_cap_count,
            fork_pins,
            restores: snapshot.restores.into_iter().map(decode_restore).collect::<Result<_>>()?,
            evicted_restore: snapshot.evicted_restore.into_iter().map(|mark| Ok(EvictedRestore {
                previous_marker: mark.previous_marker,
                link: rtdb_history::basis::RestoreLink {
                    cap: Version(required(mark.position, "an evicted restore's position")?),
                    cap_time: mark.cap.map(Timestamp),
                    marker: Version(required(mark.at, "an evicted restore's marker")?),
                    marker_commit: mark.marker_commit_micros.map(Timestamp),
                },
            })).collect::<Result<_>>()?,
            kept_names,
            inherited_undone,
            inherited_restore,
        };
        lineage.validate_restore_chain()?;
        Ok(lineage)
    }
}

fn encode_restore(restore: &Restore) -> Result<proto::RestoreEntry> {
    Ok(proto::RestoreEntry {
        position: Some(restore.position),
        cap: Some(restore.cap.0),
        marker_commit_micros: restore.marker_commit.map(|time| time.0),
        at: Some(restore.at),
        through: Some(restore.through),
        root: Some(restore.root.to_vec()),
        kept: restore.kept.map(|child| child.to_vec()),
        scope_change: restore.scope_change.as_ref().map(RestoreScopeChange::encode_message).transpose()?,
        previous_marker: restore.previous_marker,
    })
}

fn decode_restore(restore: proto::RestoreEntry) -> Result<Restore> {
    Ok(Restore {
        position: required(restore.position, "a restore's position")?,
        cap: Timestamp(required(restore.cap, "a restore's cap")?),
        marker_commit: restore.marker_commit_micros.map(Timestamp),
        at: required(restore.at, "a restore's marker")?,
        through: required(restore.through, "a restore's root coverage")?,
        root: id32(restore.root, "a restore's root")?,
        kept: restore.kept.map(|child| id16(Some(child), "a restore's kept fork")).transpose()?,
        scope_change: restore.scope_change.map(|scope| RestoreScopeChange::decode_message(&scope)).transpose()?,
        previous_marker: restore.previous_marker,
    })
}

impl Schema for Retention {
    const NAME: &'static str = RETENTION_SNAPSHOT_NAME;
    const ID: SchemaId = RETENTION_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::RetentionSnapshot {
            scoped: self.scoped.values().map(|HeldScope { hold, floor }| proto::ScopedHoldEntry {
                id: Some(hold.id.to_vec()),
                owner: Some(hold.owner.to_vec()),
                basis: Some(basis_entry(hold.basis)),
                valid_at: Some(hold.valid_at.0),
                expires_at: Some(hold.expires_at.0),
                publication: Some(proto::PublicationAddressEntry {
                    table: Some(hold.publication.table),
                    iid: Some(hold.publication.iid.0.to_vec()),
                }),
                publication_written: Some(basis_entry(hold.publication_written)),
                floor: Some(floor.0),
            }).collect(),
            pins: self.pins.iter().map(|(name, pin)| proto::HistoryPin {
                name: Some(name.clone()),
                time: Some(pin.time.0),
                expires: Some(pin.expires.0),
                after: pin.after,
                original_at: pin.at,
                cursor_started_at_micros: pin.cursor_started.map(|time| time.0),
                pin_class: Some(pin.class.number()),
                settling_request: pin.settling.map(|settling| settling.request.to_vec()),
                settles_on: pin.settling.map(|settling| settling.on.number()),
                settling_fence: pin.settling.map(|settling| settling.fence.0),
                account: pin.account.map(|account| account.id.to_vec()),
                account_quota: pin.account.map(|account| account.quota),
            }).collect(),
            window_micros: Some(self.window_micros),
            raised_position: self.raised.map(|raised| raised.position),
            raised_time: self.raised.map(|raised| raised.time.0),
            refused_pin_requests: self.refused.iter().map(|(request, until)| proto::RefusedPinRequest {
                request: Some(request.to_vec()), until: Some(until.0),
            }).collect(),
            closed_pins: self.closed.entries().map(|(name, until)| proto::ClosedPin {
                name: Some(name.clone()), until: until.map(|until| until.0),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::RetentionSnapshot::decode(bytes).map_err(malformed)?;
        let mut scoped = Map::new();
        for entry in snapshot.scoped {
            let publication = required(entry.publication, "a scoped hold's publication")?;
            let hold = ScopedHold {
                id: id16(entry.id, "a scoped hold")?,
                owner: id32(entry.owner, "a scoped hold's owner")?,
                basis: basis(entry.basis)?,
                valid_at: Timestamp(required(entry.valid_at, "a scoped hold's valid time")?),
                expires_at: Timestamp(required(entry.expires_at, "a scoped hold's expiry")?),
                publication: PublicationAddress {
                    table: required(publication.table, "a scoped hold's publication table")?,
                    iid: Iid(id16(publication.iid, "a scoped hold's publication row")?),
                },
                publication_written: basis(entry.publication_written)?,
            };
            let floor = Timestamp(required(entry.floor, "a scoped hold's floor")?);
            if scoped.insert((hold.owner, hold.id), HeldScope { hold, floor }).is_some() {
                return Err(invalid("A retention snapshot names a scoped hold twice"));
            }
        }
        let mut pins = Map::new();
        for pin in snapshot.pins {
            let name = required(pin.name, "a pin's name")?;
            let held = HistoryPinState {
                time: Timestamp(required(pin.time, "a pin's time")?),
                expires: Timestamp(required(pin.expires, "a pin's expiry")?),
                at: pin.original_at,
                after: pin.after,
                cursor_started: pin.cursor_started_at_micros.map(Timestamp),
                class: rtdb_history::history_pin::PinClass::from_number(pin.pin_class.unwrap_or_default())?,
                settling: crate::sections::settling_of(pin.settling_request, pin.settles_on, pin.settling_fence)?,
                account: crate::sections::account_of(pin.account, pin.account_quota)?,
            };
            if pins.insert(name, held).is_some() {
                return Err(invalid("A retention snapshot names a pin twice"));
            }
        }
        let raised = match (snapshot.raised_position, snapshot.raised_time) {
            (None, None) => None,
            (Some(position), Some(time)) => Some(super::retention::RaisedFloor { position, time: Timestamp(time) }),
            _ => return Err(invalid("A retention snapshot's raised floor needs both its position and its time")),
        };
        let mut refused = Map::new();
        for fence in snapshot.refused_pin_requests {
            let request = id32(fence.request, "a refused pin request")?;
            if refused.insert(request, Timestamp(required(fence.until, "a refused pin request's fence")?)).is_some() {
                return Err(invalid("A retention snapshot names a refused pin request twice"));
            }
        }
        let mut closed = Map::new();
        for entry in snapshot.closed_pins {
            let name = required(entry.name, "a closed pin's name")?;
            if closed.insert(name, entry.until.map(Timestamp)).is_some() {
                return Err(invalid("A retention snapshot names a closed pin twice"));
            }
        }
        let closed = rtdb_history::history_pin::ClosedPins::restore(closed)
            .ok_or_else(|| invalid("A retention snapshot exceeds the closed pin budget"))?;
        Ok(Self { scoped, pins, window_micros: required(snapshot.window_micros, "the history window")?, raised, refused, closed })
    }
}

impl Schema for Erasure {
    const NAME: &'static str = ERASURE_SNAPSHOT_NAME;
    const ID: SchemaId = ERASURE_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::ErasureSnapshot {
            deadlines: self.deadlines.iter().map(|(at, due)| proto::EraseDeadlineEntry {
                at: Some(*at),
                deadline: Some(due.deadline.0),
                observation: Some(match due.observation {
                    Observation::Admitted(time) => proto::erase_deadline_entry::Observation::Admitted(time.0),
                    Observation::CompactedThrough(end) => proto::erase_deadline_entry::Observation::CompactedThrough(end),
                }),
            }).collect(),
            closed_through: self.closed_through,
            applied_lineage_erases: self.applied_lineage_erases.iter().map(|((issuer, through), at)| proto::LineageMaskEntry {
                database_id: Some(issuer.to_vec()),
                position: Some(*through),
                reflected_at: Some(at.0),
            }).collect(),
            kept_counts: self.kept_counts.iter().map(|((key, place, (time, at)), rows)| proto::erasure_snapshot::KeptCount {
                schema: Some(key.table.schema.clone()), table: Some(key.table.table.clone()),
                generation: Some(key.generation), projection: Some(key.identity.to_vec()),
                place: Some(place.clone()), time: Some(time.0), admitted_version: Some(*at), rows: Some(*rows),
                origin_shard: None, origin_version: None,
            }).collect(),
            settled_events: self.settled_events.iter().map(|((key, place, event), (time, at))| proto::erasure_snapshot::SettledEvent {
                schema: key.table.schema.clone(), table: key.table.table.clone(), generation: key.generation,
                projection: key.identity.to_vec(), place: place.clone(), event: event.to_vec(), time: time.0, admitted_version: Some(*at),
            }).collect(),
            settled_corrections: self.settled_corrections.iter().map(|((version, owner), time)| proto::erasure_snapshot::SettledCorrection {
                version: *version, owner: *owner, time: time.0,
            }).collect(),
            held_copies: self.held_copies.entries(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::ErasureSnapshot::decode(bytes).map_err(malformed)?;
        let mut deadlines = Map::new();
        if snapshot.closed_through == Some(0) { return Err(invalid("Genesis cannot close an erase")); }
        let mut through = snapshot.closed_through.unwrap_or(0);
        if snapshot.deadlines.len() > OPEN_ERASURES { return Err(invalid("Too many open erase deadlines")); }
        for entry in snapshot.deadlines {
            let at = required(entry.at, "an erase's position")?;
            let deadline = Timestamp(required(entry.deadline, "an erase's deadline")?);
            let observation = match required(entry.observation, "an erase's observation")? {
                proto::erase_deadline_entry::Observation::Admitted(time) => Observation::Admitted(Timestamp(time)),
                proto::erase_deadline_entry::Observation::CompactedThrough(end) => {
                    if end <= at { return Err(invalid("A compacted erase span must advance")); }
                    Observation::CompactedThrough(end)
                }
            };
            if at <= through { return Err(invalid("Erase spans must advance without overlap")); }
            let due = Due { deadline, observation };
            through = due.through(at);
            deadlines.insert(at, due);
        }
        let mut applied_lineage_erases = Map::new();
        let mut previous: Option<(([u8; 16], u64), Version)> = None;
        for entry in snapshot.applied_lineage_erases {
            let issuer = id16(entry.database_id, "an applied ancestor erase's database")?;
            let through = required(entry.position, "an applied ancestor erase's position")?;
            let reflected = Version(required(entry.reflected_at, "the receiving version of an ancestor erase")?);
            let key = (issuer, through);
            if reflected.0 == 0 || previous.is_some_and(|(earlier, at)| {
                earlier >= key || (earlier.0 == issuer && at > reflected)
            }) {
                return Err(invalid("The reflected erase prefixes of an erasure snapshot must advance in order"));
            }
            applied_lineage_erases.insert(key, reflected);
            previous = Some((key, reflected));
        }
        let mut kept_counts = Map::new();
        for count in snapshot.kept_counts {
            let key = rtdb_index::section::SectionKey {
                table: TableRef::new(&required(count.schema, "a kept count's schema")?, &required(count.table, "a kept count's table")?),
                generation: required(count.generation, "a kept count's generation")?,
                identity: id32(count.projection, "a kept count's projection")?,
            };
            let place = required(count.place, "a kept count's place")?;
            let at = (Timestamp(required(count.time, "a kept count's time")?),
                required(count.admitted_version, "a kept count's admission version")?);
            let rows = required(count.rows, "a kept count's rows")?;
            if count.origin_shard.is_some() || count.origin_version.is_some() {
                return Err(rtdb_history::frame_header::extension_unsupported());
            }
            if rows == 0 || kept_counts.insert((key, place, at), rows).is_some() {
                return Err(invalid("An erasure snapshot has an empty or repeated kept count"));
            }
        }
        let mut settled_events = Map::new();
        for settled in snapshot.settled_events {
            let key = rtdb_index::section::SectionKey {
                table: TableRef::new(&settled.schema, &settled.table),
                generation: settled.generation,
                identity: id32(Some(settled.projection), "a settled event's projection")?,
            };
            let event = id32(Some(settled.event), "a settled event's identity")?;
            if settled_events.insert((key, settled.place, event), (Timestamp(settled.time), required(settled.admitted_version, "a settlement version")?)).is_some() {
                return Err(invalid("An erasure snapshot settles an event twice at one place"));
            }
        }
        let mut settled_corrections = Map::new();
        for settled in snapshot.settled_corrections {
            if settled_corrections.insert((settled.version, settled.owner), Timestamp(settled.time)).is_some() {
                return Err(invalid("An erasure snapshot settles an owner's corrections twice at one decision"));
            }
        }
        Ok(Self {
            deadlines, closed_through: snapshot.closed_through, applied_lineage_erases, kept_counts, settled_events,
            settled_corrections, held_copies: super::held_copies::HeldCopiesRegister::of_entries(snapshot.held_copies)?,
        })
    }
}

impl Schema for Definitions {
    const NAME: &'static str = DEFINITIONS_SNAPSHOT_NAME;
    const ID: SchemaId = DEFINITIONS_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::DefinitionsSnapshot {
            tables: self.tables.iter().map(|(table, history)| proto::TableDefinitionsEntry {
                table_schema: Some(table.schema.clone()),
                table_name: Some(table.table.clone()),
                history: history.iter().map(encode_defined).collect(),
            }).collect(),
            changed: self.changed.map(basis_entry),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::DefinitionsSnapshot::decode(bytes).map_err(malformed)?;
        let mut tables = Map::new();
        for entry in snapshot.tables {
            let table = TableRef::new(required(entry.table_schema, "a table's schema")?, required(entry.table_name, "a table's name")?);
            let history = entry.history.into_iter().map(|defined| decode_defined(&table, defined)).collect::<Result<Vec<_>>>()?;
            if history.is_empty() || !history.is_sorted_by(|left, right| left.basis.order(right.basis).is_some_and(|order| order.is_le())) {
                return Err(invalid("A table's definitions must be nonempty and ordered by basis"));
            }
            if tables.insert(table, Arc::new(history)).is_some() {
                return Err(invalid("A definitions snapshot names a table twice"));
            }
        }
        Ok(Self { tables, changed: snapshot.changed.map(|changed| basis(Some(changed))).transpose()? })
    }
}

fn encode_defined(defined: &Defined) -> proto::DefinedEntry {
    proto::DefinedEntry {
        basis: Some(basis_entry(defined.basis)),
        system_time: defined.system_time.map(|time| time.0),
        definition: Some(encode_branch_table(&defined.definition)),
        index_since: defined.carried.index_since.iter().map(|(index, since)| proto::IndexSinceEntry {
            index: Some(index.clone()),
            since: Some(basis_entry(*since)),
        }).collect(),
        count_epochs: defined.carried.count_epochs.iter().map(|(constraint, position)| proto::CountEpochEntry {
            constraint: Some(constraint.clone()),
            position: Some(*position),
        }).collect(),
    }
}

fn decode_defined(table: &TableRef, defined: proto::DefinedEntry) -> Result<Defined> {
    let mut carried = Carried::default();
    for entry in defined.index_since {
        let index = required(entry.index, "a carried index's name")?;
        if carried.index_since.insert(index, basis(entry.since)?).is_some() {
            return Err(invalid("A definition carries an index twice"));
        }
    }
    for entry in defined.count_epochs {
        let constraint = required(entry.constraint, "a carried constraint's name")?;
        if carried.count_epochs.insert(constraint, required(entry.position, "a carried counting epoch")?).is_some() {
            return Err(invalid("A definition carries a counting epoch twice"));
        }
    }
    Ok(Defined {
        basis: basis(defined.basis)?,
        system_time: defined.system_time.map(Timestamp),
        definition: decode_branch_table(table, required(defined.definition, "a table definition")?)?,
        carried,
    })
}

pub(super) fn encode_branch_table(table: &BranchTable) -> proto::BranchTableEntry {
    let encode_index = |(key, declaration): (&String, &rtdb_format::derived::IndexDeclaration)| proto::SideIndexEntry {
        key: Some(key.clone()),
        kind: Some(declaration.kind.to_string()),
        columns: declaration.columns.clone(),
        partition_columns: declaration.partition_columns.clone(),
        generation: Some(declaration.generation),
        spec: Some(declaration.spec.clone()),
    };
    proto::BranchTableEntry {
        schema: Some(encode_table_schema(&table.schema)),
        indexes: table.indexes.iter().map(|(key, index)| proto::IndexDefinitionEntry {
            key: Some(key.clone()),
            name: Some(index.name.clone()),
            column: Some(index.column.clone()),
            additional_columns: index.additional_columns.clone(),
        }).collect(),
        side_indexes: table.side_indexes.iter().map(encode_index).collect(),
        side_index_stages: table.staged_side_indexes.iter().map(|(key, stage)| proto::SideIndexStageEntry {
            declaration: Some(encode_index((key, &stage.declaration))),
            owner: Some(stage.lease.owner.clone()),
            expires_at_micros: Some(stage.lease.expires_at_micros),
        }).collect(),
        ttl_micros: table.ttl_micros,
        constraints: table.constraints.iter().map(|(key, range)| proto::CountRangeEntry {
            key: Some(key.clone()),
            table_schema: Some(range.table.schema.clone()),
            table_name: Some(range.table.table.clone()),
            index: Some(range.index.clone()),
            lower: range.lower.clone(),
            upper: range.upper.clone(),
            valid_at: range.valid_at.map(|time| time.0),
            n: Some(range.n),
        }).collect(),
        grouped_constraints: table.grouped_constraints.iter().map(|(key, count)| proto::GroupedCountEntry {
            key: Some(key.clone()),
            column: Some(count.column.clone()),
            prefix_bytes: count.prefix_bytes,
            equals: count.equals.iter().map(|(column, value)| proto::GroupEqualsEntry {
                column: Some(column.clone()),
                value: Some(value.clone()),
            }).collect(),
            valid_at: count.valid_at.map(|time| time.0),
            n: Some(count.n),
        }).collect(),
        generation: Some(table.generation),
        dropped: Some(table.dropped),
        visibility_column: table.visibility.as_ref().map(|visibility| visibility.column.clone()),
        single_label_per_tx: Some(table.single_label_per_tx),
        erasable: Some(table.erasable),
        history: Some((match table.history {
            HistoryAccess::Current => proto::HistoryAccessKind::HistoryAccessCurrent,
            HistoryAccess::Archive => proto::HistoryAccessKind::HistoryAccessArchive,
        }) as i32),
        domain: table.domain.as_ref().map(|domain| proto::DomainDeclEntry {
            name: Some(domain.name.as_str().to_owned()),
            partitioned: Some(domain.partition.is_some()),
            partition_columns: domain.partition_columns().to_vec(),
        }),
    }
}

fn decode_domain(domain: proto::DomainDeclEntry) -> Result<rtdb_value::domain::DomainDecl> {
    let partitioned = required(domain.partitioned, "a domain's partitioning")?;
    if !partitioned && !domain.partition_columns.is_empty() {
        return Err(invalid("A whole domain names no partition column"));
    }
    let decl = rtdb_value::domain::DomainDecl {
        name: rtdb_value::domain::DomainName::new(required(domain.name, "a domain's name")?)?,
        partition: partitioned.then_some(domain.partition_columns),
    };
    decl.validate()?;
    Ok(decl)
}

pub(super) fn decode_branch_table(table_ref: &TableRef, table: proto::BranchTableEntry) -> Result<BranchTable> {
    let mut indexes = BTreeMap::new();
    for entry in table.indexes {
        let index = IndexDefinition {
            name: required(entry.name, "an index's name")?,
            column: required(entry.column, "an index's column")?,
            additional_columns: entry.additional_columns,
        };
        unique(&mut indexes, required(entry.key, "an index's key")?, index, "index")?;
    }
    let decode_indexes = |entries: Vec<proto::SideIndexEntry>| {
        let mut indexes = BTreeMap::new();
        for entry in entries {
            let key = required(entry.key, "a side index's key")?;
            let kind = required(entry.kind, "a side index's kind")?
                .parse::<rtdb_format::derived::KindId>()
                .map_err(|_| invalid("A side index's kind is invalid"))?;
            let declaration = rtdb_format::derived::IndexDeclaration {
                table: table_ref.clone(),
                name: key.clone(),
                kind,
                columns: entry.columns,
                partition_columns: entry.partition_columns,
                generation: required(entry.generation, "a side index's generation")?,
                spec: entry.spec.unwrap_or_default(),
            };
            unique(&mut indexes, key, declaration, "side index")?;
        }
        Ok::<_, rtdb_value::error::Anomaly>(indexes)
    };
    let side_indexes = decode_indexes(table.side_indexes)?;
    let mut staged_side_indexes = BTreeMap::new();
    for stage in table.side_index_stages {
        let owner = required(stage.owner, "a side index stage's owner")?;
        if owner.len() > rtdb_index::lifecycle::StageLease::MAX_OWNER_BYTES {
            return Err(invalid("A side index stage's owner is too long"));
        }
        let lease = rtdb_index::lifecycle::StageLease {
            owner, expires_at_micros: required(stage.expires_at_micros, "a side index stage's expiry")?,
        };
        let entries = decode_indexes(vec![required(stage.declaration, "a side index stage's declaration")?])?;
        for (key, declaration) in entries {
            unique(&mut staged_side_indexes, key, crate::side_index_stage::SideIndexStage { declaration, lease: lease.clone() }, "side index stage")?;
        }
    }
    if staged_side_indexes.keys().any(|name| side_indexes.contains_key(name) || indexes.contains_key(name)) {
        return Err(invalid("A staged index collides with an active index"));
    }
    let mut constraints = BTreeMap::new();
    for entry in table.constraints {
        let range = CountRange {
            table: TableRef::new(required(entry.table_schema, "a count range's schema")?, required(entry.table_name, "a count range's table")?),
            index: required(entry.index, "a count range's index")?,
            lower: entry.lower,
            upper: entry.upper,
            valid_at: entry.valid_at.map(Timestamp),
            n: required(entry.n, "a count range's bound")?,
        };
        unique(&mut constraints, required(entry.key, "a count range's key")?, range, "count range")?;
    }
    let mut grouped_constraints = BTreeMap::new();
    for entry in table.grouped_constraints {
        let mut equals = BTreeMap::new();
        for equal in entry.equals {
            unique(&mut equals, required(equal.column, "a group filter's column")?, required(equal.value, "a group filter's value")?, "group filter")?;
        }
        let count = GroupedCount {
            column: required(entry.column, "a grouped count's column")?,
            prefix_bytes: entry.prefix_bytes,
            equals,
            valid_at: entry.valid_at.map(Timestamp),
            n: required(entry.n, "a grouped count's bound")?,
        };
        unique(&mut grouped_constraints, required(entry.key, "a grouped count's key")?, count, "grouped count")?;
    }
    let history = match proto::HistoryAccessKind::try_from(required(table.history, "a table's history access")?) {
        Ok(proto::HistoryAccessKind::HistoryAccessCurrent) => HistoryAccess::Current,
        Ok(proto::HistoryAccessKind::HistoryAccessArchive) => HistoryAccess::Archive,
        _ => return Err(invalid("A table's history access is unknown")),
    };
    Ok(BranchTable {
        schema: decode_table_schema(required(table.schema, "a table's schema")?)?,
        indexes,
        side_indexes,
        staged_side_indexes,
        ttl_micros: table.ttl_micros,
        constraints,
        grouped_constraints,
        generation: required(table.generation, "a table's generation")?,
        dropped: required(table.dropped, "a table's dropped flag")?,
        visibility: table.visibility_column.map(|column| Visibility { column }),
        single_label_per_tx: required(table.single_label_per_tx, "a table's label rule")?,
        erasable: required(table.erasable, "a table's erasable flag")?,
        history,
        domain: table.domain.map(decode_domain).transpose()?,
    })
}

fn encode_table_schema(schema: &TableSchema) -> proto::TableSchemaEntry {
    proto::TableSchemaEntry {
        kind: Some(match schema {
            TableSchema::Open(columns) => proto::table_schema_entry::Kind::Open(encode_fields(columns)),
            TableSchema::Declared(declared) => {
                let (key, columns) = declared.parts();
                proto::table_schema_entry::Kind::Declared(proto::DeclaredSchemaEntry {
                    key: Some(encode_scalar(key)),
                    columns: Some(encode_fields(columns)),
                })
            }
        }),
    }
}

fn decode_table_schema(schema: proto::TableSchemaEntry) -> Result<TableSchema> {
    Ok(match required(schema.kind, "a table schema's kind")? {
        proto::table_schema_entry::Kind::Open(columns) => TableSchema::Open(decode_fields(columns)?),
        proto::table_schema_entry::Kind::Declared(declared) => TableSchema::Declared(DeclaredSchema::from_parts(
            decode_scalar(required(declared.key, "a declared schema's key")?)?,
            decode_fields(required(declared.columns, "a declared schema's columns")?)?,
        )),
    })
}

/// `fields` as the `rtdb.fold.LogicalFields` message, which rtdb-tx's outcome family carries a declared schema as.
pub fn logical_fields(fields: &StructFields<LogicalType>) -> proto::LogicalFields { encode_fields(fields) }

/// The fields `fields` carries, refusing a field named twice.
pub fn logical_fields_of(fields: proto::LogicalFields) -> Result<StructFields<LogicalType>> { decode_fields(fields) }

fn encode_fields(fields: &StructFields<LogicalType>) -> proto::LogicalFields {
    proto::LogicalFields {
        fields: fields.iter().map(|(name, ty)| proto::LogicalField {
            name: Some(name.clone()),
            r#type: Some(encode_logical(ty).into()),
        }).collect(),
    }
}

fn decode_fields(fields: proto::LogicalFields) -> Result<StructFields<LogicalType>> {
    let mut decoded = StructFields::new();
    for field in fields.fields {
        let name = required(field.name, "a field's name")?;
        let ty = decode_logical(unboxed::<proto::LogicalTypeEntry>(required(field.r#type, "a field's type")?))?;
        if decoded.insert(name, ty).is_some() {
            return Err(invalid("A struct names a field twice"));
        }
    }
    Ok(decoded)
}

fn encode_logical(ty: &LogicalType) -> proto::LogicalTypeEntry {
    use proto::logical_type_entry::Kind;
    let kind = match ty {
        LogicalType::Nothing => Kind::Nothing(proto::EmptyType {}),
        LogicalType::Null => Kind::Null(proto::EmptyType {}),
        LogicalType::Scalar(scalar) => Kind::Scalar(encode_scalar(scalar)),
        LogicalType::List { kind, element } => Kind::List(proto::ListType {
            kind: Some(encode_list_kind(kind)),
            element: Some(encode_logical(element).into()),
        }.into()),
        LogicalType::Struct(fields) => Kind::Struct(encode_fields(fields).into()),
        LogicalType::Maybe(inner) => Kind::Maybe(encode_logical(inner).into()),
        LogicalType::Union(legs) => Kind::Union(proto::UnionType { legs: legs.iter().map(encode_logical).collect() }.into()),
        LogicalType::RunEndEncoded { width, value } => Kind::RunEndEncoded(proto::RunEndEncodedType {
            width: Some((match width {
                RunEndWidth::I16 => proto::RunEndWidthKind::RunEndWidthI16,
                RunEndWidth::I32 => proto::RunEndWidthKind::RunEndWidthI32,
                RunEndWidth::I64 => proto::RunEndWidthKind::RunEndWidthI64,
            }) as i32),
            value: Some(encode_logical(value).into()),
        }.into()),
    };
    proto::LogicalTypeEntry { kind: Some(kind) }
}

fn decode_logical(ty: proto::LogicalTypeEntry) -> Result<LogicalType> {
    use proto::logical_type_entry::Kind;
    Ok(match required(ty.kind, "a logical type's kind")? {
        Kind::Nothing(_) => LogicalType::Nothing,
        Kind::Null(_) => LogicalType::Null,
        Kind::Scalar(scalar) => LogicalType::Scalar(decode_scalar(scalar)?),
        Kind::List(list) => {
            let list = unboxed::<proto::ListType>(list);
            LogicalType::List {
                kind: decode_list_kind(required(list.kind, "a list's kind")?)?,
                element: Box::new(decode_logical(unboxed::<proto::LogicalTypeEntry>(required(list.element, "a list's element")?))?),
            }
        }
        Kind::Struct(fields) => LogicalType::Struct(decode_fields(unboxed::<proto::LogicalFields>(fields))?),
        Kind::Maybe(inner) => LogicalType::Maybe(Box::new(decode_logical(unboxed::<proto::LogicalTypeEntry>(inner))?)),
        Kind::Union(union) => LogicalType::Union(
            unboxed::<proto::UnionType>(union).legs.into_iter().map(decode_logical).collect::<Result<OrderedSet<_>>>()?,
        ),
        Kind::RunEndEncoded(run) => {
            let run = unboxed::<proto::RunEndEncodedType>(run);
            let width = match proto::RunEndWidthKind::try_from(required(run.width, "a run-end width")?) {
                Ok(proto::RunEndWidthKind::RunEndWidthI16) => RunEndWidth::I16,
                Ok(proto::RunEndWidthKind::RunEndWidthI32) => RunEndWidth::I32,
                Ok(proto::RunEndWidthKind::RunEndWidthI64) => RunEndWidth::I64,
                _ => return Err(invalid("A run-end width is unknown")),
            };
            LogicalType::RunEndEncoded { width, value: Box::new(decode_logical(unboxed::<proto::LogicalTypeEntry>(required(run.value, "a run-end value")?))?) }
        }
    })
}

fn encode_list_kind(kind: &ListKind) -> proto::ListKindEntry {
    use proto::list_kind_entry::Kind;
    proto::ListKindEntry {
        kind: Some(match kind {
            ListKind::List => Kind::List(proto::EmptyType {}),
            ListKind::Set => Kind::Set(proto::EmptyType {}),
            ListKind::Map { sorted } => Kind::MapSorted(*sorted),
            ListKind::FixedSizeList(size) => Kind::FixedSizeList(*size),
            ListKind::TimestampTzRange => Kind::TimestampTzRange(proto::EmptyType {}),
        }),
    }
}

fn decode_list_kind(kind: proto::ListKindEntry) -> Result<ListKind> {
    use proto::list_kind_entry::Kind;
    Ok(match required(kind.kind, "a list kind")? {
        Kind::List(_) => ListKind::List,
        Kind::Set(_) => ListKind::Set,
        Kind::MapSorted(sorted) => ListKind::Map { sorted },
        Kind::FixedSizeList(size) => ListKind::FixedSizeList(size),
        Kind::TimestampTzRange(_) => ListKind::TimestampTzRange,
    })
}

fn encode_scalar(scalar: &ScalarType) -> proto::ScalarTypeEntry {
    use proto::scalar_type_entry::Kind;
    let empty = proto::EmptyType {};
    let kind = match scalar {
        ScalarType::Bool => Kind::Bool(empty),
        ScalarType::I8 => Kind::I8(empty),
        ScalarType::I16 => Kind::I16(empty),
        ScalarType::I32 => Kind::I32(empty),
        ScalarType::I64 => Kind::I64(empty),
        ScalarType::U8 => Kind::U8(empty),
        ScalarType::U16 => Kind::U16(empty),
        ScalarType::U32 => Kind::U32(empty),
        ScalarType::U64 => Kind::U64(empty),
        ScalarType::F16 => Kind::F16(empty),
        ScalarType::F32 => Kind::F32(empty),
        ScalarType::F64 => Kind::F64(empty),
        ScalarType::Utf8 => Kind::Utf8(empty),
        ScalarType::Binary => Kind::Binary(empty),
        ScalarType::FixedSizeBinary(size) => Kind::FixedSizeBinary(*size),
        ScalarType::Decimal { precision, scale, bit_width } => Kind::Decimal(proto::DecimalType {
            precision: Some(*precision),
            scale: Some(*scale),
            bit_width: Some(u32::from(*bit_width)),
        }),
        ScalarType::DateDay => Kind::DateDay(empty),
        ScalarType::DateMilli => Kind::DateMilli(empty),
        ScalarType::Time { unit, bit_width } => Kind::Time(proto::TimeType {
            unit: Some(encode_time_unit(*unit)),
            bit_width: Some(u32::from(*bit_width)),
        }),
        ScalarType::Timestamp { unit, timezone } => Kind::Timestamp(proto::TimestampType {
            unit: Some(encode_time_unit(*unit)),
            timezone: timezone.clone(),
        }),
        ScalarType::Duration(unit) => Kind::Duration(encode_time_unit(*unit)),
        ScalarType::Interval(unit) => Kind::Interval((match unit {
            IntervalUnit::YearMonth => proto::IntervalUnitKind::IntervalUnitYearMonth,
            IntervalUnit::DayTime => proto::IntervalUnitKind::IntervalUnitDayTime,
            IntervalUnit::MonthDayNano => proto::IntervalUnitKind::IntervalUnitMonthDayNano,
        }) as i32),
        ScalarType::IntervalMonthDayMicro => Kind::IntervalMonthDayMicro(empty),
        ScalarType::Keyword => Kind::Keyword(empty),
        ScalarType::Uuid => Kind::Uuid(empty),
        ScalarType::Uri => Kind::Uri(empty),
        ScalarType::Oid => Kind::Oid(empty),
        ScalarType::RegClass => Kind::RegClass(empty),
        ScalarType::RegProc => Kind::RegProc(empty),
    };
    proto::ScalarTypeEntry { kind: Some(kind) }
}

fn decode_scalar(scalar: proto::ScalarTypeEntry) -> Result<ScalarType> {
    use proto::scalar_type_entry::Kind;
    let width = |bits: Option<u32>, what: &str| -> Result<u32> { required(bits, what) };
    Ok(match required(scalar.kind, "a scalar type's kind")? {
        Kind::Bool(_) => ScalarType::Bool,
        Kind::I8(_) => ScalarType::I8,
        Kind::I16(_) => ScalarType::I16,
        Kind::I32(_) => ScalarType::I32,
        Kind::I64(_) => ScalarType::I64,
        Kind::U8(_) => ScalarType::U8,
        Kind::U16(_) => ScalarType::U16,
        Kind::U32(_) => ScalarType::U32,
        Kind::U64(_) => ScalarType::U64,
        Kind::F16(_) => ScalarType::F16,
        Kind::F32(_) => ScalarType::F32,
        Kind::F64(_) => ScalarType::F64,
        Kind::Utf8(_) => ScalarType::Utf8,
        Kind::Binary(_) => ScalarType::Binary,
        Kind::FixedSizeBinary(size) => ScalarType::FixedSizeBinary(size),
        Kind::Decimal(decimal) => ScalarType::Decimal {
            precision: required(decimal.precision, "a decimal's precision")?,
            scale: required(decimal.scale, "a decimal's scale")?,
            bit_width: u16::try_from(width(decimal.bit_width, "a decimal's width")?)
                .map_err(|_| invalid("A decimal's width is out of range"))?,
        },
        Kind::DateDay(_) => ScalarType::DateDay,
        Kind::DateMilli(_) => ScalarType::DateMilli,
        Kind::Time(time) => ScalarType::Time {
            unit: decode_time_unit(required(time.unit, "a time's unit")?)?,
            bit_width: u8::try_from(width(time.bit_width, "a time's width")?)
                .map_err(|_| invalid("A time's width is out of range"))?,
        },
        Kind::Timestamp(timestamp) => ScalarType::Timestamp {
            unit: decode_time_unit(required(timestamp.unit, "a timestamp's unit")?)?,
            timezone: timestamp.timezone,
        },
        Kind::Duration(unit) => ScalarType::Duration(decode_time_unit(unit)?),
        Kind::Interval(unit) => ScalarType::Interval(match proto::IntervalUnitKind::try_from(unit) {
            Ok(proto::IntervalUnitKind::IntervalUnitYearMonth) => IntervalUnit::YearMonth,
            Ok(proto::IntervalUnitKind::IntervalUnitDayTime) => IntervalUnit::DayTime,
            Ok(proto::IntervalUnitKind::IntervalUnitMonthDayNano) => IntervalUnit::MonthDayNano,
            _ => return Err(invalid("An interval unit is unknown")),
        }),
        Kind::IntervalMonthDayMicro(_) => ScalarType::IntervalMonthDayMicro,
        Kind::Keyword(_) => ScalarType::Keyword,
        Kind::Uuid(_) => ScalarType::Uuid,
        Kind::Uri(_) => ScalarType::Uri,
        Kind::Oid(_) => ScalarType::Oid,
        Kind::RegClass(_) => ScalarType::RegClass,
        Kind::RegProc(_) => ScalarType::RegProc,
    })
}

fn encode_time_unit(unit: TimeUnit) -> i32 {
    (match unit {
        TimeUnit::Second => proto::TimeUnitKind::TimeUnitSecond,
        TimeUnit::Millisecond => proto::TimeUnitKind::TimeUnitMillisecond,
        TimeUnit::Microsecond => proto::TimeUnitKind::TimeUnitMicrosecond,
        TimeUnit::Nanosecond => proto::TimeUnitKind::TimeUnitNanosecond,
    }) as i32
}

fn decode_time_unit(unit: i32) -> Result<TimeUnit> {
    match proto::TimeUnitKind::try_from(unit) {
        Ok(proto::TimeUnitKind::TimeUnitSecond) => Ok(TimeUnit::Second),
        Ok(proto::TimeUnitKind::TimeUnitMillisecond) => Ok(TimeUnit::Millisecond),
        Ok(proto::TimeUnitKind::TimeUnitMicrosecond) => Ok(TimeUnit::Microsecond),
        Ok(proto::TimeUnitKind::TimeUnitNanosecond) => Ok(TimeUnit::Nanosecond),
        _ => Err(invalid("A time unit is unknown")),
    }
}

/// A recursive protobuf field as its value, whether the generated code boxes it or not.
fn unboxed<T>(value: impl Into<Box<T>>) -> T { *value.into() }

fn unique<V>(map: &mut BTreeMap<String, V>, key: String, value: V, what: &str) -> Result<()> {
    match map.insert(key, value) {
        None => Ok(()),
        Some(_) => Err(invalid(format!("A table definition names a {what} twice"))),
    }
}

pub(super) fn basis_entry(basis: Basis) -> proto::BasisEntry {
    proto::BasisEntry { database_id: Some(basis.database_id().to_vec()), version: Some(basis.position()) }
}

pub(super) fn basis(entry: Option<proto::BasisEntry>) -> Result<Basis> {
    let entry = required(entry, "a basis")?;
    Ok(Basis::new(id16(entry.database_id, "a basis")?, required(entry.version, "a basis version")?))
}

pub(super) fn id16(bytes: Option<Vec<u8>>, what: &str) -> Result<[u8; 16]> {
    bytes.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| invalid(format!("A register snapshot requires a 16-byte id for {what}")))
}

pub(super) fn id32(bytes: Option<Vec<u8>>, what: &str) -> Result<[u8; 32]> {
    bytes.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| invalid(format!("A register snapshot requires 32 bytes for {what}")))
}

pub(super) fn required<T>(value: Option<T>, what: &str) -> Result<T> {
    value.ok_or_else(|| invalid(format!("A register snapshot requires {what}")))
}

pub(super) fn malformed(error: prost::DecodeError) -> Anomaly { invalid(error.to_string()) }

pub(super) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SNAPSHOT, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::TimedCut;

    use super::super::{KeptFork, RestoreRecord, held_copies_step::HeldCopiesStep};

    #[test]
    fn catalog_head_recovers_the_exact_cut_between_punctures_and_root() -> Result<()> {
        use crate::sections::BATCH_SEAL_BYTES;
        use proto::flush_cut::Tip;
        use rtdb_value::coord::DatabaseId;

        let punctured = vec![
            Punctured { issuer: DatabaseId([3; 16]), erase: Version(0) },
            Punctured { issuer: DatabaseId([4; 16]), erase: Version(u64::MAX) },
        ];
        let root = rtdb_catalog::publish::RootPublish {
            frontier: Version(9),
            through: Lsn(8),
            root: [1; 32],
            chain: [3; 32],
            fold: [4; 32],
            t_through: Timestamp(-5),
            reader_lease_floor: Timestamp::MIN,
            writer_history_floor: 0,
        };
        let seal = [6; BATCH_SEAL_BYTES];
        for (cut, pending) in [
            (None, None),
            (Some(FlushCut::Boundary { end: Lsn(7), through_tx: None }),
             Some(proto::FlushCut { through_tx: None, tip: Some(Tip::BoundaryEnd(7)) })),
            (Some(FlushCut::Boundary { end: Lsn(7), through_tx: Some(Version(0)) }),
             Some(proto::FlushCut { through_tx: Some(0), tip: Some(Tip::BoundaryEnd(7)) })),
            (Some(FlushCut::Own { through_tx: Version(u64::MAX), seal }),
             Some(proto::FlushCut { through_tx: Some(u64::MAX), tip: Some(Tip::Seal(seal.to_vec())) })),
        ] {
            let head = CatalogHead {
                punctured: punctured.clone(), pending_flush_cut: cut, last_root_publish: Some(root.clone()),
            };
            let declared = proto::CatalogHeadSnapshot {
                punctured: punctured.iter().map(|p| proto::Punctured {
                    issuer: Some(p.issuer.0.to_vec()), erase: Some(p.erase.0),
                }).collect(),
                pending_flush_cut: pending,
                last_root_publish: Some(RootPublish(root.clone()).to_proto()?),
            }.encode_to_vec();
            assert_eq!(head.encode()?, declared);
            assert_eq!(CatalogHead::try_decode(&declared)?, head);
        }
        Ok(())
    }

    #[test]
    fn catalog_head_rejects_torn_duplicate_and_malformed_pending_fields() -> Result<()> {
        let only_cut = [18, 2, 24, 7];
        assert_eq!(CatalogHead::try_decode(&only_cut)?.pending_flush_cut(),
            Some(FlushCut::Boundary { end: Lsn(7), through_tx: None }));
        // Dropping the entire optional field leaves a valid shorter message.
        // The enclosing section must protect its length and contents.
        assert_eq!(CatalogHead::try_decode(&[])?, CatalogHead::default());
        for end in 1..only_cut.len() {
            assert!(CatalogHead::try_decode(&only_cut[..end]).is_err());
        }
        for malformed in [
            &[18, 0][..],
            &[18, 2, 16, 7],
            &[18, 2, 8, 7],
            &[18, 130, 0, 24, 7],
            &[18, 3, 24, 135, 0],
            &[18, 4, 24, 7, 24, 9],
            &[18, 2, 24, 7, 18, 2, 24, 8],
            &[18, 2, 24, 7, 10, 0],
            &[18, 2, 24, 7, 34, 0],
        ] {
            assert!(CatalogHead::try_decode(malformed).is_err());
        }
        Ok(())
    }

    #[test]
    fn definitions_round_trip_declared_types_indexes_and_carried_runs() -> Result<()> {
        let fields: StructFields<LogicalType> = [
            ("_id".to_owned(), LogicalType::Scalar(ScalarType::Utf8)),
            ("tags".to_owned(), LogicalType::List { kind: ListKind::Set, element: Box::new(LogicalType::Scalar(ScalarType::Keyword)) }),
            ("at".to_owned(), LogicalType::Maybe(Box::new(LogicalType::Scalar(ScalarType::Timestamp {
                unit: TimeUnit::Microsecond, timezone: Some("UTC".into()),
            })))),
            ("shape".to_owned(), LogicalType::Struct([("x".to_owned(), LogicalType::Scalar(ScalarType::Decimal {
                precision: 9, scale: 2, bit_width: 128,
            }))].into())),
            ("either".to_owned(), LogicalType::Union([LogicalType::Null, LogicalType::Scalar(ScalarType::I64)].into())),
            ("runs".to_owned(), LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(LogicalType::Scalar(ScalarType::Interval(IntervalUnit::MonthDayNano))) }),
        ].into();
        let table = BranchTable {
            schema: TableSchema::default().declare(&fields)?,
            indexes: [("by_tag".to_owned(), IndexDefinition { name: "by_tag".into(), column: "tags".into(), additional_columns: vec!["at".into()] })].into(),
            side_indexes: [("search".to_owned(), rtdb_format::derived::IndexDeclaration {
                table: TableRef::new("public", "docs"),
                name: "search".into(),
                kind: rtdb_format::derived::KindId::literal("vector"),
                columns: vec!["shape".into()],
                partition_columns: vec![],
                generation: 2,
                spec: vec![1, 1, 0, 0, 0, 8],
            })].into(),
            staged_side_indexes: [("body_search".to_owned(), crate::side_index_stage::SideIndexStage::new(rtdb_format::derived::IndexDeclaration {
                table: TableRef::new("public", "docs"),
                name: "body_search".into(),
                kind: crate::index::sql::SEARCH_KIND,
                columns: vec!["body".into()],
                partition_columns: vec![],
                generation: 4,
                spec: rtdb_text::spec::SearchSpec::named("simple", false).unwrap().encode(),
            }, b"builder".to_vec(), 300))].into(),
            ttl_micros: Some(5),
            constraints: [("few".to_owned(), CountRange {
                table: TableRef::new("public", "docs"), index: "by_tag".into(), lower: Some(vec![1]), upper: None, valid_at: Some(Timestamp(7)), n: 3,
            })].into(),
            grouped_constraints: [("per".to_owned(), GroupedCount {
                column: "tags".into(), prefix_bytes: Some(2), equals: [("kind".to_owned(), vec![9])].into(), valid_at: None, n: 4,
            })].into(),
            generation: 6,
            visibility: Some(Visibility { column: "label".into() }),
            single_label_per_tx: true,
            erasable: true,
            history: HistoryAccess::Archive,
            ..BranchTable::default()
        };
        let mut definitions = Definitions::default();
        let head = TimedCut { basis: Basis::new([1; 16], 4), system_time: Timestamp(40) };
        definitions.define(TableRef::new("public", "docs"), table, head, Timestamp::MIN, 8)?;
        definitions.define(TableRef::new("public", "open"), BranchTable::default(), head, Timestamp::MIN, 8)?;
        let decoded = Definitions::try_decode(&definitions.encode()?)?;
        assert_eq!(decoded.tables, definitions.tables);
        assert_eq!(decoded.changed, definitions.changed);
        assert_eq!(decoded.encode()?, definitions.encode()?);
        Ok(())
    }

    #[test]
    fn lineage_preserves_sparse_valid_times_across_nested_fork_caps() -> Result<()> {
        let mut lineage = Lineage::genesis([1; 16]);
        lineage.caps = vec![
            ForkCap { at: 5, position: 4, system_time: Timestamp(200), valid_time: Some(Timestamp(-10)) },
            ForkCap { at: 8, position: 6, system_time: Timestamp(300), valid_time: None },
            ForkCap { at: 9, position: 7, system_time: Timestamp(400), valid_time: Some(Timestamp(0)) },
        ];
        let decoded = Lineage::try_decode(&lineage.encode()?)?;
        assert_eq!(decoded.caps, lineage.caps);
        assert_eq!(decoded.inherited_cap(Version(5)).unwrap().valid_time, Some(Timestamp(-10)));
        assert_eq!(decoded.inherited_cap(Version(6)).unwrap().valid_time, Some(Timestamp(0)));
        assert_eq!(decoded.inherited_cap(Version(10)), None);
        Ok(())
    }

    #[test]
    fn lineage_refuses_incomplete_unknown_or_duplicate_valid_time_entries() -> Result<()> {
        let mut lineage = Lineage::genesis([1; 16]);
        lineage.caps.push(ForkCap { at: 5, position: 4, system_time: Timestamp(200), valid_time: Some(Timestamp(100)) });
        for (cap_index, valid_time) in [(None, Some(50)), (Some(0), None), (Some(1), Some(50)), (Some(0), Some(150))] {
            let mut bytes = lineage.encode()?;
            LineageSnapshotBitemporalExt {
                cap_valid_times: vec![BitemporalCapValidTime { cap_index, valid_time }],
            }.encode(&mut bytes).unwrap();
            assert_eq!(Lineage::try_decode(&bytes).unwrap_err().code.name, crate::errors::FOLD_INVALID_SNAPSHOT.name);
        }
        Ok(())
    }

    #[test]
    fn lineage_round_trips_its_edge_caps_pins_restores_and_kept_names() -> Result<()> {
        let mut lineage = Lineage::genesis([1; 16]);
        lineage.edge = Some(ForkEdge { predecessor: SpaceId([3; 32]), through: Lsn(2), frontier: Version(9), evidence: [4; 32] });
        lineage.depth = 1;
        lineage.ancestors.push(Ancestor { database_id: [5; 16], forked_at: 2 });
        lineage.restore(RestoreRecord {
            position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(300 + 1_000)), at: 10, through: 9, root: [9; 32],
            kept: Some(KeptFork { child: [2; 16], name: "kept".into() }), scope_change: None, previous_marker: None,
        })?;
        lineage.inherited_undone.push(rtdb_history::basis::UndoneSpan { cap: 0, marker: 2 });
        lineage.inherited_restore = lineage.inherited_undone.last().copied();
        let decoded = Lineage::try_decode(&lineage.encode()?)?;
        assert_eq!((&decoded.inherited_undone, decoded.inherited_restore), (&lineage.inherited_undone, lineage.inherited_restore));
        assert!(decoded.receipt_undone(1) && decoded.receipt_undone(5), "a reopened checkpoint judges inherited and own restores");
        assert!(!decoded.receipt_undone(2) && !decoded.receipt_undone(3));
        assert_eq!(decoded.id.0, lineage.id.0);
        assert_eq!(decoded.edge, lineage.edge);
        assert_eq!((decoded.depth, decoded.succeeds_loss), (lineage.depth, lineage.succeeds_loss));
        assert_eq!(decoded.ancestors, lineage.ancestors);
        assert_eq!(decoded.caps, lineage.caps);
        assert_eq!(decoded.fork_pins.fork_pins().collect::<Vec<_>>(), lineage.fork_pins.fork_pins().collect::<Vec<_>>());
        assert_eq!(decoded.restores, lineage.restores);
        assert_eq!(decoded.evicted_restore, lineage.evicted_restore);
        assert_eq!(decoded.kept_names, lineage.kept_names);
        Ok(())
    }

    #[tokio::test]
    async fn snapshot_reopen_preserves_the_time_intervals_of_evicted_restores() -> Result<()> {
        use rtdb_history::basis::History;

        let mut lineage = Lineage::genesis([1; 16]);
        for step in 0..super::super::MAX_RESTORES as u64 + 2 {
            let cap = 10 * step + 3;
            let marker = cap + 5;
            lineage.restore(RestoreRecord {
                position: cap, cap: Timestamp(cap as i64), marker_commit: Some(Timestamp(marker as i64)),
                at: marker, through: marker - 1, root: [0; 32], kept: None, scope_change: None,
                previous_marker: lineage.last_restore_marker(),
            })?;
        }
        let reopened = Lineage::try_decode(&lineage.encode()?)?;
        assert_eq!(reopened.evicted_restore.len(), 2);
        let encoded = lineage.encode()?;
        let original = proto::LineageSnapshot::decode(encoded.as_slice()).unwrap();
        let mut invalid_partition = original.clone();
        invalid_partition.restore_cap_count = Some(invalid_partition.caps.len() as u64 + 1);
        assert!(Lineage::try_decode(&invalid_partition.encode_to_vec()).is_err());
        let mut missing = original.clone();
        missing.evicted_restore.remove(0);
        assert!(Lineage::try_decode(&missing.encode_to_vec()).is_err());
        let mut detached = original.clone();
        detached.restores[0].previous_marker = None;
        assert!(Lineage::try_decode(&detached.encode_to_vec()).is_err());
        let mut timed_genesis = original.clone();
        timed_genesis.evicted_restore[0].position = Some(0);
        assert!(Lineage::try_decode(&timed_genesis.encode_to_vec()).is_err());
        let mut explicit_sentinel = original.clone();
        explicit_sentinel.evicted_restore[0].cap = Some(i64::MIN);
        assert!(Lineage::try_decode(&explicit_sentinel.encode_to_vec()).is_err());
        let mut partial = original;
        partial.restores[0].position = Some(5);
        assert!(Lineage::try_decode(&partial.encode_to_vec()).is_err());
        let links = reopened.restore_links().collect::<Vec<_>>();
        let head = History::new(Basis::new([1; 16], 1_000), Version(0), None);
        for (ask, cap, marker) in [(4, 3, 8), (14, 13, 18)] {
            let error = head.open_as_of(Timestamp(ask), Some(Timestamp(1_000)), &links, |_| async {
                unreachable!("the retained signed interval must be judged before looking up a batch")
            }, ()).await.unwrap_err();
            assert_eq!(error.code.name, rtdb_value::error::CUT_UNDONE);
            assert_eq!(error.context["cap-position"], cap);
            assert_eq!(error.context["restored-marker"], marker);
            let held = History::retention_version_at(Version(1_000), Timestamp(ask), Some(Timestamp(1_000)), &links, |_| async {
                unreachable!("the retained signed interval already identifies the held version")
            }).await?;
            assert_eq!(held, Version(cap));
        }
        Ok(())
    }

    #[test]
    fn erase_spans_require_ordered_complete_observations() {
        use proto::erase_deadline_entry::Observation::{Admitted, CompactedThrough};
        let entry = |at, observation| proto::EraseDeadlineEntry { at: Some(at), deadline: Some(900), observation };
        for deadlines in [
            vec![entry(4, None)],
            vec![entry(4, Some(CompactedThrough(4)))],
            vec![entry(4, Some(CompactedThrough(8))), entry(7, Some(Admitted(100)))],
            vec![entry(4, Some(Admitted(100))), entry(4, Some(Admitted(100)))],
            vec![entry(5, Some(Admitted(100))), entry(4, Some(Admitted(100)))],
        ] {
            let snapshot = proto::ErasureSnapshot { deadlines, ..Default::default() };
            assert!(Erasure::try_decode(&snapshot.encode_to_vec()).is_err());
        }
    }

    #[test]
    fn retention_erasure_witness_and_catalog_round_trip() -> Result<()> {
        let mut retention = Retention::default();
        retention.set_window(60_000_000)?;
        retention.refused.insert([4; 32], Timestamp(90));
        retention.closed.close("early-closed", None);
        assert!(retention.closed.rejects("early-closed", Timestamp(120), None));
        retention.closed.close("unbounded-closed", None);
        retention.apply_pin("nightly".into(), HistoryPinState { time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: Some(1), cursor_started: None, class: rtdb_history::history_pin::PinClass::Durable, settling: None, account: None }, None, rtdb_history::history_pin::PinLimits { read: 8, durable: 8, system: 8 })?;
        let window = rtdb_history::history_pin::CursorPinWindow::starting(Timestamp(20), Some(Timestamp(10)))?;
        retention.apply_cursor_pin("cursor".into(), HistoryPinState {
            time: Timestamp(10), expires: window.expires, at: Some(4), after: Some(3), cursor_started: Some(Timestamp(20)), class: rtdb_history::history_pin::PinClass::Read,
            settling: None, account: None,
        }, 4, Some(Timestamp(20)), rtdb_history::history_pin::PinLimits { read: 8, durable: 8, system: 8 })?;
        let hold = ScopedHold {
            id: [8; 16], owner: [7; 32], basis: Basis::new([1; 16], 2), valid_at: Timestamp(5), expires_at: Timestamp(50),
            publication: PublicationAddress { table: 3, iid: Iid([4; 16]) }, publication_written: Basis::new([1; 16], 1),
        };
        retention.scoped.insert((hold.owner, hold.id), HeldScope { hold, floor: Timestamp(1) });
        let decoded = Retention::try_decode(&retention.encode()?)?;
        assert_eq!((decoded.scoped, decoded.pins, decoded.window_micros), (retention.scoped.clone(), retention.pins.clone(), retention.window_micros));
        assert_eq!(decoded.refused, retention.refused);
        assert_eq!(decoded.closed, retention.closed);

        let mut erasure = Erasure::default();
        erasure.deadlines.insert(4, Due { deadline: Timestamp(400), observation: Observation::Admitted(Timestamp(100)) });
        erasure.closed_through = Some(2);
        erasure.record_lineage_masks(Version(11), &[([5; 16], 7)]);
        for (at, step) in [(5, HeldCopiesStep::Written { copies: 2 }), (6, HeldCopiesStep::Finished { copies: 2 })] {
            erasure.held_copies.step(at, [6; 32], step)?;
        }
        erasure.held_copies.step(9, [7; 32], HeldCopiesStep::Written { copies: 3 })?;
        erasure.held_copies.step(10, [7; 32], HeldCopiesStep::Removed { part: 0, more: true })?;
        let decoded = Erasure::try_decode(&erasure.encode()?)?;
        assert_eq!(decoded.held_copies, erasure.held_copies);
        assert_eq!((decoded.deadlines, decoded.closed_through, decoded.applied_lineage_erases),
            (erasure.deadlines.clone(), erasure.closed_through, erasure.applied_lineage_erases.clone()));

        let witness = HeadWitness(Some(Timestamp(800)));
        assert_eq!(HeadWitness::try_decode(&witness.encode()?)?, witness);
        let cut = HeadCut::anchored(TimedCut { basis: Basis::new([1; 16], 9), system_time: Timestamp(900) }, &witness.encode()?, b"lineage", b"erasure");
        assert_eq!(HeadCut::try_decode(&cut.encode()?)?, cut);
        assert!(HeadCut::try_decode(&proto::HeadCutSnapshot { basis: Some(basis_entry(cut.0.basis)), history_digest: Some(cut.1.to_vec()), system_time: None }.encode_to_vec()).is_err(),
            "a head cut without its system time is refused");
        let mut catalog = CatalogHead::default();
        catalog.puncture(Punctured { issuer: rtdb_value::coord::DatabaseId([1; 16]), erase: rtdb_value::coord::Version(2) });
        assert_eq!(CatalogHead::try_decode(&catalog.encode()?)?, catalog);
        Ok(())
    }

    #[test]
    fn oversized_close_snapshot_cannot_silently_displace_a_name() {
        let snapshot = proto::RetentionSnapshot {
            window_micros: Some(60_000_000),
            closed_pins: (0..=rtdb_history::history_pin::MAX_CLOSED_PINS)
                .map(|i| proto::ClosedPin { name: Some(i.to_string()), until: None }).collect(),
            ..Default::default()
        };
        assert_eq!(Retention::try_decode(&snapshot.encode_to_vec()).unwrap_err().code.name, "rtdb.fold/invalid-snapshot");
    }

    #[test]
    fn a_register_snapshot_missing_a_required_field_refuses() {
        assert_eq!(Lineage::try_decode(&[]).unwrap_err().code.name, "rtdb.fold/invalid-snapshot");
        assert_eq!(Retention::try_decode(&[]).unwrap_err().code.name, "rtdb.fold/invalid-snapshot");
        let unknown_history = proto::DefinitionsSnapshot {
            tables: vec![proto::TableDefinitionsEntry { table_schema: Some("public".into()), table_name: Some("docs".into()), history: Vec::new() }],
            changed: None,
        };
        assert_eq!(Definitions::try_decode(&unknown_history.encode_to_vec()).unwrap_err().code.name, "rtdb.fold/invalid-snapshot");
    }
}
