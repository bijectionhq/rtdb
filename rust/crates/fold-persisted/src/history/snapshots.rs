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
    record_reader::RecordReader,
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
    scoped_hold::{ExpiresAt, HoldFloor, PublicationAddress, ScopedHold, WrittenAt},
    sections::{FlushCut, Punctured, RootPublish, catalog::head_wire, fields::{read_maybe, write_maybe}},
};
use {rtdb_domain::scope::ScopeTagColumn, rtdb_value::needed::{counted, whole}};

use rtdb_history::history_pin::HistoryPinState;

use crate::said_limits::{self, Ends, EndsTold};
use super::folded_fields::{self, CapFields, CountFields, CountRow, EdgeFields, HoldFields, MarkFields, PinFields, RestoreFields, SettledFields};
use super::erasure::open::{Entry as OpenEntry, Observation, OpenErases};
use super::lineage::{Caps, EvictedRestore};
use super::snapshots_step::{self, RaisedFloorState};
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
            system_time: Timestamp(SNAPSHOT.required(snapshot.system_time, "the head's system time")?),
        }, SNAPSHOT.fixed::<32>(snapshot.history_digest, "the head history digest")?))
    }
}

impl Schema for HeadWitness {
    const NAME: &'static str = HEAD_WITNESS_SNAPSHOT_NAME;
    const ID: SchemaId = HEAD_WITNESS_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(write_maybe(self.persisted()))
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Ok(super::witness::reopened(read_maybe(bytes).map_err(unread)?))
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
            edge: self.edge.map(encode_fork_edge),
            depth: Some(self.depth),
            succeeds_loss: self.succeeds_loss.map(|lost| lost.to_vec()),
            ancestors: encode_ancestors(&self.ancestors),
            restore_cap_count: Some(self.caps.restore_count() as u64),
            caps: encode_fork_caps(self.caps.all()),
            fork_pins: encode_fork_pins(&self.fork_pins),
            restores: self.restores.iter().map(encode_restore).collect::<Result<_>>()?,
            evicted_restore: self.evicted_restore.iter().map(|EvictedRestore { link, previous_marker }| proto::RestoreMarkEntry {
                previous_marker: *previous_marker,
                position: Some(link.cap.0),
                cap: link.cap_time.map(|time| time.0),
                at: Some(link.marker.0),
                marker_commit_micros: link.marker_commit.map(|time| time.0),
            }).collect(),
            kept_names: encode_kept_names(&self.kept_names),
            inherited_undone: self.inherited_undone.iter().copied().map(encode_undone_span).collect(),
            inherited_restore: self.inherited_restore.map(encode_undone_span),
            ancestors_count: Some(self.ancestors.len() as u64),
            caps_count: Some(self.caps.all().len() as u64),
            fork_pins_count: Some(self.fork_pins.fork_pins().count() as u64),
            restores_count: Some(self.restores.len() as u64),
            evicted_restore_count: Some(self.evicted_restore.len() as u64),
            kept_names_count: Some(self.kept_names.len() as u64),
            inherited_undone_count: Some(self.inherited_undone.len() as u64),
            cap_valid_times_count: Some(count_cap_valid_times(self.caps.all())),
        }.encode_to_vec();
        append_cap_valid_times(&mut out, self.caps.all())?;
        Ok(out)
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::LineageSnapshot::decode(bytes).map_err(malformed)?;
        let ext = LineageSnapshotBitemporalExt::decode(bytes).map_err(malformed)?;
        let caps = decode_lineage_caps(snapshot.caps_count, snapshot.caps, snapshot.cap_valid_times_count, ext.cap_valid_times, snapshot.restore_cap_count)?;
        let fork_pins = decode_fork_pins(snapshot.fork_pins_count, snapshot.fork_pins)?;
        let kept_names = decode_kept_names(snapshot.kept_names_count, snapshot.kept_names)?;
        let inherited_undone = listed(snapshot.inherited_undone_count, snapshot.inherited_undone, "inherited_undone")?
            .into_iter().map(decode_undone_span).collect::<Result<Vec<_>>>()?;
        let inherited_restore = snapshot.inherited_restore.map(decode_undone_span).transpose()?;
        let lineage = Self {
            id: LineageId(SNAPSHOT.fixed::<16>(snapshot.id, "the lineage id")?),
            edge: snapshot.edge.map(decode_fork_edge).transpose()?,
            depth: SNAPSHOT.required(snapshot.depth, "the fork depth")?,
            succeeds_loss: snapshot.succeeds_loss.map(|lost| SNAPSHOT.fixed::<16>(Some(lost), "the lost predecessor")).transpose()?,
            ancestors: decode_ancestors(snapshot.ancestors_count, snapshot.ancestors)?,
            caps,
            fork_pins,
            restores: listed(snapshot.restores_count, snapshot.restores, "restores")?.into_iter().map(decode_restore).collect::<Result<_>>()?,
            evicted_restore: listed(snapshot.evicted_restore_count, snapshot.evicted_restore, "evicted_restore")?.into_iter().map(|mark| {
                let MarkFields { position, cap, at, marker_commit_micros, previous_marker } = folded_fields::restore_mark(mark);
                Ok(EvictedRestore {
                    previous_marker,
                    link: rtdb_history::basis::RestoreLink {
                        cap: Version(SNAPSHOT.required(position, "an evicted restore's position")?),
                        cap_time: cap.map(Timestamp),
                        marker: Version(SNAPSHOT.required(at, "an evicted restore's marker")?),
                        marker_commit: marker_commit_micros.map(Timestamp),
                    },
                })
            }).collect::<Result<_>>()?,
            kept_names,
            inherited_undone,
            inherited_restore,
        };
        lineage.validate_restore_chain()?;
        Ok(lineage)
    }
}

fn encode_fork_edge(edge: ForkEdge) -> proto::ForkEdgeEntry {
    proto::ForkEdgeEntry {
        predecessor: Some(edge.predecessor.0.to_vec()),
        through: Some(edge.through.0),
        frontier: Some(edge.frontier.0),
        evidence: Some(edge.evidence.to_vec()),
    }
}

fn encode_ancestors(ancestors: &[Ancestor]) -> Vec<proto::AncestorEntry> {
    ancestors.iter().map(|ancestor| proto::AncestorEntry {
        database_id: Some(ancestor.database_id.to_vec()),
        forked_at: Some(ancestor.forked_at),
    }).collect()
}

fn encode_fork_caps(caps: &[ForkCap]) -> Vec<proto::ForkCapEntry> {
    caps.iter().map(|cap| proto::ForkCapEntry {
        at: Some(cap.at),
        position: Some(cap.position),
        system_time: Some(cap.system_time.0),
    }).collect()
}

fn encode_fork_pins(fork_pins: &ForkPins) -> Vec<proto::PinnedForkEntry> {
    fork_pins.fork_pins().map(|(child, pin)| proto::PinnedForkEntry {
        child: Some(child.to_vec()),
        at: Some(pin.at.0),
        root: Some(pin.root.to_vec()),
    }).collect()
}

fn encode_kept_names(kept_names: &Map<[u8; 16], String>) -> Vec<proto::KeptNameEntry> {
    kept_names.iter().map(|(child, name)| proto::KeptNameEntry {
        child: Some(child.to_vec()),
        name: Some(name.clone()),
    }).collect()
}

fn encode_undone_span(span: rtdb_history::basis::UndoneSpan) -> proto::UndoneSpanEntry {
    proto::UndoneSpanEntry { cap: Some(span.cap), marker: Some(span.marker) }
}

fn count_cap_valid_times(caps: &[ForkCap]) -> u64 {
    caps.iter().filter(|cap| cap.valid_time.is_some()).count() as u64
}

fn append_cap_valid_times(out: &mut Vec<u8>, caps: &[ForkCap]) -> Result<()> {
    let cap_valid_times = encode_cap_valid_times(caps)?;
    if !cap_valid_times.is_empty() {
        out.extend_from_slice(&LineageSnapshotBitemporalExt { cap_valid_times }.encode_to_vec());
    }
    Ok(())
}

fn encode_cap_valid_times(caps: &[ForkCap]) -> Result<Vec<BitemporalCapValidTime>> {
    let mut cap_valid_times = Vec::new();
    for (index, cap) in caps.iter().enumerate() {
        if let Some(time) = cap.valid_time {
            let index = snapshots_step::cap_index_u32(index)
                .ok_or_else(|| invalid("A lineage fork cap index exceeds u32"))?;
            cap_valid_times.push(BitemporalCapValidTime { cap_index: Some(index), valid_time: Some(time.0) });
        }
    }
    Ok(cap_valid_times)
}

fn decode_lineage_caps(
    caps_count: Option<u64>,
    raw_caps: Vec<proto::ForkCapEntry>,
    valid_times_count: Option<u64>,
    valid_times: Vec<BitemporalCapValidTime>,
    restore_cap_count: Option<u64>,
) -> Result<Caps> {
    let mut caps = listed(caps_count, raw_caps, "caps")?.into_iter().map(decode_fork_cap).collect::<Result<Vec<_>>>()?;
    apply_cap_valid_times(&mut caps, listed(valid_times_count, valid_times, "cap_valid_times")?)?;
    let restore_count = usize::try_from(SNAPSHOT.required(restore_cap_count, "the restore cap count")?)
        .map_err(|_| invalid("The restore cap count exceeds the address space"))?;
    let restore_has_valid_time = caps.iter().take(restore_count).any(|cap| cap.valid_time.is_some());
    if !snapshots_step::restore_cap_count_valid(restore_count, caps.len(), restore_has_valid_time) {
        return Err(invalid("The restore cap partition is invalid"));
    }
    Caps::split(caps, restore_count).ok_or_else(|| invalid("The restore cap partition is invalid"))
}

fn decode_fork_cap(cap: proto::ForkCapEntry) -> Result<ForkCap> {
    let CapFields { at, position, system_time } = folded_fields::cap(cap);
    Ok(ForkCap {
        at: SNAPSHOT.required(at, "a fork cap's position")?,
        position: SNAPSHOT.required(position, "a fork cap's cut")?,
        system_time: Timestamp(SNAPSHOT.required(system_time, "a fork cap's time")?),
        valid_time: None,
    })
}

fn apply_cap_valid_times(caps: &mut [ForkCap], entries: Vec<BitemporalCapValidTime>) -> Result<()> {
    for entry in entries {
        let index = SNAPSHOT.required(entry.cap_index, "a valid-time entry's fork cap index")?;
        let time = Timestamp(SNAPSHOT.required(entry.valid_time, "a fork cap's valid time")?);
        let cap = caps.get_mut(index as usize).ok_or_else(|| invalid("A valid-time entry names an absent fork cap"))?;
        if cap.valid_time.replace(time).is_some() {
            return Err(invalid("A lineage snapshot sets a fork cap's valid time twice"));
        }
    }
    Ok(())
}

fn decode_fork_pins(count: Option<u64>, entries: Vec<proto::PinnedForkEntry>) -> Result<ForkPins> {
    let mut fork_pins = ForkPins::default();
    for pin in listed(count, entries, "fork_pins")? {
        let child = SNAPSHOT.fixed::<16>(pin.child, "a pinned fork's child")?;
        SNAPSHOT.once(fork_pins.fork_pin(&child).is_none(), "a pinned fork")?;
        fork_pins.pin_fork(child, PinnedRoot {
            at: Lsn(SNAPSHOT.required(pin.at, "a pinned fork's position")?),
            root: SNAPSHOT.fixed::<32>(pin.root, "a pinned fork's root")?,
        })?;
    }
    Ok(fork_pins)
}

fn decode_kept_names(count: Option<u64>, entries: Vec<proto::KeptNameEntry>) -> Result<Map<[u8; 16], String>> {
    let mut kept_names = Map::new();
    for kept in listed(count, entries, "kept_names")? {
        let child = SNAPSHOT.fixed::<16>(kept.child, "a kept fork")?;
        SNAPSHOT.once(kept_names.insert(child, SNAPSHOT.required(kept.name, "a kept fork's name")?).is_none(), "a kept fork")?;
    }
    Ok(kept_names)
}

fn decode_undone_span(span: proto::UndoneSpanEntry) -> Result<rtdb_history::basis::UndoneSpan> {
    let span = rtdb_history::basis::UndoneSpan {
        cap: SNAPSHOT.required(span.cap, "an inherited restore's cap")?,
        marker: SNAPSHOT.required(span.marker, "an inherited restore's marker")?,
    };
    if !span.valid() {
        return Err(invalid("An inherited restore's cap must precede its marker"));
    }
    Ok(span)
}

fn decode_fork_edge(edge: proto::ForkEdgeEntry) -> Result<ForkEdge> {
    let EdgeFields { predecessor, through, evidence, frontier } = folded_fields::edge(edge);
    Ok(ForkEdge {
        predecessor: SpaceId(SNAPSHOT.fixed::<32>(predecessor, "a fork edge's predecessor")?),
        through: Lsn(SNAPSHOT.required(through, "a fork edge's position")?),
        frontier: Version(SNAPSHOT.required(frontier, "a fork edge's version")?),
        evidence: SNAPSHOT.fixed::<32>(evidence, "a fork edge's evidence")?,
    })
}

fn decode_ancestors(count: Option<u64>, entries: Vec<proto::AncestorEntry>) -> Result<Vec<Ancestor>> {
    listed(count, entries, "ancestors")?.into_iter().map(|ancestor| Ok(Ancestor {
        database_id: SNAPSHOT.fixed::<16>(ancestor.database_id, "an ancestor")?,
        forked_at: SNAPSHOT.required(ancestor.forked_at, "an ancestor's fork position")?,
    })).collect()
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
    let RestoreFields {
        position, cap, at, through, root, kept, scope_change, previous_marker, marker_commit_micros,
    } = folded_fields::restore(restore);
    Ok(Restore {
        position: SNAPSHOT.required(position, "a restore's position")?,
        cap: Timestamp(SNAPSHOT.required(cap, "a restore's cap")?),
        marker_commit: marker_commit_micros.map(Timestamp),
        at: SNAPSHOT.required(at, "a restore's marker")?,
        through: SNAPSHOT.required(through, "a restore's root coverage")?,
        root: SNAPSHOT.fixed::<32>(root, "a restore's root")?,
        kept: kept.map(|child| SNAPSHOT.fixed::<16>(Some(child), "a restore's kept fork")).transpose()?,
        scope_change: scope_change.map(|scope| RestoreScopeChange::decode_message(&scope)).transpose()?,
        previous_marker,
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
                expires_at: Some(hold.expires_at.0.0),
                publication: Some(proto::PublicationAddressEntry {
                    table: Some(hold.publication.table),
                    iid: Some(hold.publication.iid.0.to_vec()),
                }),
                publication_written: Some(basis_entry(hold.publication_written.0)),
                floor: Some(floor.0.0),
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
            scoped_count: Some(self.scoped.len() as u64),
            pins_count: Some(self.pins.len() as u64),
            refused_pin_requests_count: Some(self.refused.len() as u64),
            closed_pins_count: Some(self.closed.entries().count() as u64),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::RetentionSnapshot::decode(bytes).map_err(malformed)?;
        let scoped = decode_scoped_holds(snapshot.scoped_count, snapshot.scoped)?;
        let pins = decode_history_pins(snapshot.pins_count, snapshot.pins)?;
        let raised = decode_raised_floor(snapshot.raised_position, snapshot.raised_time)?;
        let refused = decode_refused_pins(snapshot.refused_pin_requests_count, snapshot.refused_pin_requests)?;
        let closed = decode_closed_pins(snapshot.closed_pins_count, snapshot.closed_pins)?;
        Ok(Self { scoped, pins, window_micros: SNAPSHOT.required(snapshot.window_micros, "the history window")?, raised, refused, closed })
    }
}

fn decode_scoped_holds(
    count: Option<u64>,
    entries: Vec<proto::ScopedHoldEntry>,
) -> Result<Map<([u8; 32], [u8; 16]), HeldScope>> {
    let mut scoped = Map::new();
    for entry in listed(count, entries, "scoped")? {
        let HoldFields {
            id, owner, basis: held_basis, valid_at, expires_at, publication, publication_written, floor,
        } = folded_fields::scoped_hold(entry);
        let publication = SNAPSHOT.required(publication, "a scoped hold's publication")?;
        let hold = ScopedHold {
            id: SNAPSHOT.fixed::<16>(id, "a scoped hold")?,
            owner: SNAPSHOT.fixed::<32>(owner, "a scoped hold's owner")?,
            basis: basis(held_basis)?,
            valid_at: Timestamp(SNAPSHOT.required(valid_at, "a scoped hold's valid time")?),
            expires_at: ExpiresAt(Timestamp(SNAPSHOT.required(expires_at, "a scoped hold's expiry")?)),
            publication: PublicationAddress {
                table: SNAPSHOT.required(publication.table, "a scoped hold's publication table")?,
                iid: Iid(SNAPSHOT.fixed::<16>(publication.iid, "a scoped hold's publication row")?),
            },
            publication_written: WrittenAt(basis(publication_written)?),
        };
        let floor = HoldFloor(Timestamp(SNAPSHOT.required(floor, "a scoped hold's floor")?));
        SNAPSHOT.once(scoped.insert((hold.owner, hold.id), HeldScope { hold, floor }).is_none(), "a scoped hold")?;
    }
    Ok(scoped)
}

fn decode_history_pins(
    count: Option<u64>,
    entries: Vec<proto::HistoryPin>,
) -> Result<Map<String, HistoryPinState>> {
    let mut pins = Map::new();
    for pin in listed(count, entries, "pins")? {
        let PinFields {
            name, time, expires, after, original_at, cursor_started_at_micros, pin_class, settling_request, settles_on,
            settling_fence, account, account_quota,
        } = folded_fields::pin(pin);
        let name = SNAPSHOT.required(name, "a pin's name")?;
        let held = HistoryPinState {
            time: Timestamp(SNAPSHOT.required(time, "a pin's time")?),
            expires: Timestamp(SNAPSHOT.required(expires, "a pin's expiry")?),
            at: original_at,
            after,
            cursor_started: cursor_started_at_micros.map(Timestamp),
            class: rtdb_history::history_pin::PinClass::from_number(SNAPSHOT.required(pin_class, "a pin's class")?)?,
            settling: crate::sections::settling_of(settling_request, settles_on, settling_fence)?,
            account: crate::sections::account_of(account, account_quota)?,
        };
        SNAPSHOT.once(pins.insert(name, held).is_none(), "a pin")?;
    }
    Ok(pins)
}

fn decode_raised_floor(
    position: Option<u64>,
    time: Option<i64>,
) -> Result<Option<super::retention::RaisedFloor>> {
    match snapshots_step::raised_floor_fields_state(position.is_some(), time.is_some()) {
        RaisedFloorState::Absent => Ok(None),
        RaisedFloorState::Complete => match (position, time) {
            (Some(position), Some(time)) => Ok(Some(super::retention::RaisedFloor { position, time: Timestamp(time) })),
            _ => Err(invalid("A retention snapshot's raised floor needs both its position and its time")),
        },
        RaisedFloorState::Partial => Err(invalid("A retention snapshot's raised floor needs both its position and its time")),
    }
}

fn decode_refused_pins(
    count: Option<u64>,
    entries: Vec<proto::RefusedPinRequest>,
) -> Result<Map<[u8; 32], Timestamp>> {
    let mut refused = Map::new();
    for fence in listed(count, entries, "refused_pin_requests")? {
        let request = SNAPSHOT.fixed::<32>(fence.request, "a refused pin request")?;
        let until = Timestamp(SNAPSHOT.required(fence.until, "a refused pin request's fence")?);
        SNAPSHOT.once(refused.insert(request, until).is_none(), "a refused pin request")?;
    }
    Ok(refused)
}

fn decode_closed_pins(
    count: Option<u64>,
    entries: Vec<proto::ClosedPin>,
) -> Result<rtdb_history::history_pin::ClosedPins> {
    let mut closed = Map::new();
    for entry in listed(count, entries, "closed_pins")? {
        let name = SNAPSHOT.required(entry.name, "a closed pin's name")?;
        SNAPSHOT.once(closed.insert(name, entry.until.map(Timestamp)).is_none(), "a closed pin")?;
    }
    rtdb_history::history_pin::ClosedPins::restore(closed)
        .ok_or_else(|| invalid("A retention snapshot exceeds the closed pin budget"))
}

impl Schema for Erasure {
    const NAME: &'static str = ERASURE_SNAPSHOT_NAME;
    const ID: SchemaId = ERASURE_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let held_copies = self.held_copies.entries();
        Ok(proto::ErasureSnapshot {
            deadlines: self.open.entries().iter().map(|entry| proto::EraseDeadlineEntry {
                at: Some(entry.start),
                deadline: Some(entry.deadline),
                observation: Some(match entry.observation {
                    Observation::Admitted(time) => proto::erase_deadline_entry::Observation::Admitted(time),
                    Observation::CompactedThrough(end) => proto::erase_deadline_entry::Observation::CompactedThrough(end),
                }),
            }).collect(),
            closed_through: self.open.closed(),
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
                schema: Some(key.table.schema.clone()), table: Some(key.table.table.clone()), generation: Some(key.generation),
                projection: Some(key.identity.to_vec()), place: Some(place.clone()), event: Some(event.to_vec()), time: Some(time.0),
                admitted_version: Some(*at),
            }).collect(),
            settled_corrections: self.settled_corrections.iter().map(|((version, owner), time)| proto::erasure_snapshot::SettledCorrection {
                version: Some(*version), owner: Some(*owner), time: Some(time.0),
            }).collect(),
            deadlines_count: Some(self.open.entries().len() as u64),
            held_copies_count: Some(counted(&held_copies)),
            held_copies,
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::ErasureSnapshot::decode(bytes).map_err(malformed)?;
        let open = decode_open_erases(snapshot.closed_through, snapshot.deadlines_count, snapshot.deadlines)?;
        let applied_lineage_erases = decode_applied_lineage_erases(snapshot.applied_lineage_erases)?;
        let kept_counts = decode_kept_counts(snapshot.kept_counts)?;
        let settled_events = decode_settled_events(snapshot.settled_events)?;
        let settled_corrections = decode_settled_corrections(snapshot.settled_corrections)?;
        let held_copies = super::held_copies::HeldCopiesRegister::of_entries(
            listed(snapshot.held_copies_count, snapshot.held_copies, "held_copies")?,
        )?;
        Ok(Self { open: Arc::new(open), applied_lineage_erases, kept_counts, settled_events, settled_corrections, held_copies })
    }
}

fn decode_open_erases(
    closed_through: Option<u64>,
    count: Option<u64>,
    deadlines: Vec<proto::EraseDeadlineEntry>,
) -> Result<OpenErases> {
    let entries = listed(count, deadlines, "deadlines")?.into_iter().map(|entry| Ok(OpenEntry {
        start: SNAPSHOT.required(entry.at, "an erase's position")?,
        deadline: SNAPSHOT.required(entry.deadline, "an erase's deadline")?,
        observation: match SNAPSHOT.required(entry.observation, "an erase's observation")? {
            proto::erase_deadline_entry::Observation::Admitted(time) => Observation::Admitted(time),
            proto::erase_deadline_entry::Observation::CompactedThrough(end) => Observation::CompactedThrough(end),
        },
    })).collect::<Result<Vec<_>>>()?;
    OpenErases::restored(closed_through, entries)
        .ok_or_else(|| invalid("The open erases must advance without overlap, above the closed ones and within their cap"))
}

fn decode_applied_lineage_erases(
    entries: Vec<proto::LineageMaskEntry>,
) -> Result<Map<([u8; 16], u64), Version>> {
    let applied = entries.into_iter().map(|entry| {
        let issuer = SNAPSHOT.fixed::<16>(entry.database_id, "an applied ancestor erase's database")?;
        let through = SNAPSHOT.required(entry.position, "an applied ancestor erase's position")?;
        let reflected = Version(SNAPSHOT.required(entry.reflected_at, "the receiving version of an ancestor erase")?);
        if !snapshots_step::reflected_version_valid(reflected.0) {
            return Err(invalid("An ancestor erase is reflected at a version of its receiver"));
        }
        Ok(((issuer, through), reflected))
    }).collect::<Result<Vec<_>>>()?;
    SNAPSHOT.ascending(&applied, |(earlier, at), (key, reflected)| {
        snapshots_step::applied_erase_ascending(earlier < key, earlier.0 == key.0, at.0, reflected.0)
    }, "the reflected erase prefixes")?;
    Ok(applied.into_iter().collect())
}

type KeptCountKey = (rtdb_index::section::SectionKey, Vec<u8>, (Timestamp, u64));

fn decode_kept_counts(entries: Vec<proto::erasure_snapshot::KeptCount>) -> Result<Map<KeptCountKey, u64>> {
    let mut kept_counts = Map::new();
    for count in entries {
        let key = rtdb_index::section::SectionKey {
            table: TableRef::new(&SNAPSHOT.required(count.schema, "a kept count's schema")?, &SNAPSHOT.required(count.table, "a kept count's table")?),
            generation: SNAPSHOT.required(count.generation, "a kept count's generation")?,
            identity: SNAPSHOT.fixed::<32>(count.projection, "a kept count's projection")?,
        };
        let place = SNAPSHOT.required(count.place, "a kept count's place")?;
        let at = (Timestamp(SNAPSHOT.required(count.time, "a kept count's time")?),
            SNAPSHOT.required(count.admitted_version, "a kept count's admission version")?);
        let rows = SNAPSHOT.required(count.rows, "a kept count's rows")?;
        if snapshots_step::kept_count_has_unsupported_origin(count.origin_shard.is_some(), count.origin_version.is_some()) {
            return Err(rtdb_frame_evidence::frame_header::extension_unsupported());
        }
        let dup = kept_counts.insert((key, place, at), rows).is_some();
        if !snapshots_step::kept_count_rows_valid(rows, dup) {
            return Err(invalid("An erasure snapshot has an empty or repeated kept count"));
        }
    }
    Ok(kept_counts)
}

type SettledEventKey = (rtdb_index::section::SectionKey, Vec<u8>, [u8; 32]);

fn decode_settled_events(
    entries: Vec<proto::erasure_snapshot::SettledEvent>,
) -> Result<Map<SettledEventKey, (Timestamp, u64)>> {
    let mut settled_events = Map::new();
    for settled in entries {
        let SettledFields { schema, table, generation, projection, place, event, time, admitted_version } = folded_fields::settled(settled);
        let key = rtdb_index::section::SectionKey {
            table: TableRef::new(&SNAPSHOT.required(schema, "a settled event's schema")?,
                &SNAPSHOT.required(table, "a settled event's table")?),
            generation: SNAPSHOT.required(generation, "a settled event's generation")?,
            identity: SNAPSHOT.fixed::<32>(projection, "a settled event's projection")?,
        };
        let place = SNAPSHOT.required(place, "a settled event's place")?;
        let event = SNAPSHOT.fixed::<32>(event, "a settled event's identity")?;
        let at = (Timestamp(SNAPSHOT.required(time, "the time of a settlement")?),
            SNAPSHOT.required(admitted_version, "a settlement version")?);
        if settled_events.insert((key, place, event), at).is_some() {
            return Err(invalid("An erasure snapshot settles an event twice at one place"));
        }
    }
    Ok(settled_events)
}

fn decode_settled_corrections(
    entries: Vec<proto::erasure_snapshot::SettledCorrection>,
) -> Result<Map<(u64, u32), Timestamp>> {
    let mut settled_corrections = Map::new();
    for settled in entries {
        let decision = (SNAPSHOT.required(settled.version, "the version of a settled correction")?,
            SNAPSHOT.required(settled.owner, "the owner of a settled correction")?);
        let time = Timestamp(SNAPSHOT.required(settled.time, "the time of a settled correction")?);
        if settled_corrections.insert(decision, time).is_some() {
            return Err(invalid("An erasure snapshot settles an owner's corrections twice at one decision"));
        }
    }
    Ok(settled_corrections)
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
            let table = TableRef::new(SNAPSHOT.required(entry.table_schema, "a table's schema")?, SNAPSHOT.required(entry.table_name, "a table's name")?);
            let history = entry.history.into_iter().map(|defined| decode_defined(&table, defined)).collect::<Result<Vec<_>>>()?;
            let sorted = history.is_sorted_by(|left, right| left.basis.order(right.basis).is_some_and(|order| order.is_le()));
            if !snapshots_step::definition_history_valid(history.is_empty(), sorted) {
                return Err(invalid("A table's definitions must be nonempty and ordered by basis"));
            }
            SNAPSHOT.once(tables.insert(table, Arc::new(history)).is_none(), "a table")?;
        }
        Ok(Self { tables, changed: snapshot.changed.map(|changed| basis(Some(changed))).transpose()?, ..Self::default() })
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
        let index = SNAPSHOT.required(entry.index, "a carried index's name")?;
        SNAPSHOT.once(carried.index_since.insert(index, basis(entry.since)?).is_none(), "a carried index")?;
    }
    for entry in defined.count_epochs {
        let constraint = SNAPSHOT.required(entry.constraint, "a carried constraint's name")?;
        let position = SNAPSHOT.required(entry.position, "a carried counting epoch")?;
        SNAPSHOT.once(carried.count_epochs.insert(constraint, position).is_none(), "a carried counting epoch")?;
    }
    Ok(Defined {
        basis: basis(defined.basis)?,
        system_time: defined.system_time.map(Timestamp),
        definition: decode_branch_table(table, SNAPSHOT.required(defined.definition, "a table definition")?)?,
        carried,
    })
}

pub(super) fn encode_branch_table(table: &BranchTable) -> proto::BranchTableEntry {
    let encode_index = |(key, declaration): (&String, &rtdb_schema_vocab::index_declaration::IndexDeclaration)| proto::SideIndexEntry {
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
        constraints: table.constraints.iter().map(|(key, range)| folded_fields::count_message(CountRow {
            key: key.clone(),
            schema: range.table.schema.clone(),
            table: range.table.table.clone(),
            index: range.index.clone(),
            ends: Ends { lower: range.lower.clone(), upper: range.upper.clone(), valid_at: range.valid_at.map(|time| time.0) },
            n: range.n,
        })).collect(),
        grouped_constraints: table.grouped_constraints.iter().map(|(key, count)| proto::GroupedCountEntry {
            key: Some(key.clone()),
            column: Some(count.column.clone()),
            width: Some(said_limits::group_width_message(count.prefix_bytes)),
            equals: count.equals.iter().map(|(column, value)| proto::GroupEqualsEntry {
                column: Some(column.clone()),
                value: Some(value.clone()),
            }).collect(),
            valid_at: Some(said_limits::valid_at_message(count.valid_at.map(|time| time.0))),
            n: Some(count.n),
        }).collect(),
        generation: Some(table.generation),
        dropped: Some(table.dropped),
        visible_by: Some(match &table.visibility {
            Some(visibility) => proto::branch_table_entry::VisibleBy::VisibilityColumn(visibility.column.clone()),
            None => proto::branch_table_entry::VisibleBy::NoneNamed(rtdb_tx_contract::fold::EmptyType {}),
        }),
        constraints_count: Some(table.constraints.len() as u64),
        grouped_constraints_count: Some(table.grouped_constraints.len() as u64),
        single_scope_per_tx: Some(table.single_scope_per_tx),
        erasable: Some(table.erasable),
        history: Some((match table.history {
            HistoryAccess::Current => proto::HistoryAccessKind::HistoryAccessCurrent,
            HistoryAccess::Archive => proto::HistoryAccessKind::HistoryAccessArchive,
        }) as i32),
    }
}

pub(super) fn decode_branch_table(table_ref: &TableRef, table: proto::BranchTableEntry) -> Result<BranchTable> {
    let indexes = decode_table_indexes(table.indexes)?;
    let side_indexes = decode_side_indexes(table_ref, table.side_indexes)?;
    let staged_side_indexes = decode_staged_side_indexes(table_ref, table.side_index_stages, &side_indexes, &indexes)?;
    let constraints = decode_constraints(table.constraints_count, table.constraints)?;
    let grouped_constraints = decode_grouped_constraints(table.grouped_constraints_count, table.grouped_constraints)?;
    let history = decode_history_access(SNAPSHOT.required(table.history, "a table's history access")?)?;
    Ok(BranchTable {
        schema: decode_table_schema(SNAPSHOT.required(table.schema, "a table's schema")?)?,
        indexes,
        side_indexes,
        staged_side_indexes,
        ttl_micros: table.ttl_micros,
        constraints,
        grouped_constraints,
        generation: SNAPSHOT.required(table.generation, "a table's generation")?,
        dropped: SNAPSHOT.required(table.dropped, "a table's dropped flag")?,
        visibility: match SNAPSHOT.required(table.visible_by, "whether a table names a label column")? {
            proto::branch_table_entry::VisibleBy::VisibilityColumn(column) => Some(ScopeTagColumn { column }),
            proto::branch_table_entry::VisibleBy::NoneNamed(_) => None,
        },
        single_scope_per_tx: SNAPSHOT.required(table.single_scope_per_tx, "a table's label rule")?,
        erasable: SNAPSHOT.required(table.erasable, "a table's erasable flag")?,
        history,
    })
}

fn decode_table_indexes(entries: Vec<proto::IndexDefinitionEntry>) -> Result<BTreeMap<String, IndexDefinition>> {
    let mut indexes = BTreeMap::new();
    for entry in entries {
        let index = IndexDefinition {
            name: SNAPSHOT.required(entry.name, "an index's name")?,
            column: SNAPSHOT.required(entry.column, "an index's column")?,
            additional_columns: entry.additional_columns,
        };
        SNAPSHOT.once(indexes.insert(SNAPSHOT.required(entry.key, "an index's key")?, index).is_none(), "an index")?;
    }
    Ok(indexes)
}

fn decode_side_indexes(
    table_ref: &TableRef,
    entries: Vec<proto::SideIndexEntry>,
) -> Result<BTreeMap<String, rtdb_schema_vocab::index_declaration::IndexDeclaration>> {
    let mut indexes = BTreeMap::new();
    for entry in entries {
        let key = SNAPSHOT.required(entry.key, "a side index's key")?;
        let kind = SNAPSHOT.required(entry.kind, "a side index's kind")?
            .parse::<rtdb_schema_vocab::index_declaration::KindId>()
            .map_err(|_| invalid("A side index's kind is invalid"))?;
        let declaration = rtdb_schema_vocab::index_declaration::IndexDeclaration {
            table: table_ref.clone(),
            name: key.clone(),
            kind,
            columns: entry.columns,
            partition_columns: entry.partition_columns,
            generation: SNAPSHOT.required(entry.generation, "a side index's generation")?,
            spec: SNAPSHOT.required(entry.spec, "a side index's declaration")?,
        };
        SNAPSHOT.once(indexes.insert(key, declaration).is_none(), "a side index")?;
    }
    Ok(indexes)
}

fn decode_staged_side_indexes(
    table_ref: &TableRef,
    stages: Vec<proto::SideIndexStageEntry>,
    side_indexes: &BTreeMap<String, rtdb_schema_vocab::index_declaration::IndexDeclaration>,
    indexes: &BTreeMap<String, IndexDefinition>,
) -> Result<BTreeMap<String, crate::side_index_stage::SideIndexStage>> {
    let mut staged_side_indexes = BTreeMap::new();
    for stage in stages {
        let owner = SNAPSHOT.required(stage.owner, "a side index stage's owner")?;
        if !snapshots_step::stage_owner_len_valid(owner.len(), rtdb_index::lifecycle::StageLease::MAX_OWNER_BYTES) {
            return Err(invalid("A side index stage's owner is too long"));
        }
        let lease = rtdb_index::lifecycle::StageLease {
            owner, expires_at_micros: SNAPSHOT.required(stage.expires_at_micros, "a side index stage's expiry")?,
        };
        let entries = decode_side_indexes(table_ref, vec![SNAPSHOT.required(stage.declaration, "a side index stage's declaration")?])?;
        for (key, declaration) in entries {
            SNAPSHOT.once(staged_side_indexes.insert(key, crate::side_index_stage::SideIndexStage { declaration, lease: lease.clone() }).is_none(), "a side index stage")?;
        }
    }
    if staged_side_indexes.keys().any(|name| side_indexes.contains_key(name) || indexes.contains_key(name)) {
        return Err(invalid("A staged index collides with an active index"));
    }
    Ok(staged_side_indexes)
}

fn decode_constraints(
    count: Option<u64>,
    entries: Vec<proto::CountRangeEntry>,
) -> Result<BTreeMap<String, CountRange>> {
    let mut constraints = BTreeMap::new();
    for entry in listed(count, entries, "constraints")? {
        let CountFields { key, schema, table, index, ends: EndsTold { lower, upper, valid_at }, n } = folded_fields::count(entry);
        let range = CountRange {
            table: TableRef::new(SNAPSHOT.required(schema, "a count range's schema")?, SNAPSHOT.required(table, "a count range's table")?),
            index: SNAPSHOT.required(index, "a count range's index")?,
            lower: SNAPSHOT.required(lower, "a count range's lower end")?,
            upper: SNAPSHOT.required(upper, "a count range's upper end")?,
            valid_at: SNAPSHOT.required(valid_at, "a count range's valid time")?.map(Timestamp),
            n: SNAPSHOT.required(n, "a count range's bound")?,
        };
        SNAPSHOT.once(constraints.insert(SNAPSHOT.required(key, "a count range's key")?, range).is_none(), "a count range")?;
    }
    Ok(constraints)
}

fn decode_grouped_constraints(
    count: Option<u64>,
    entries: Vec<proto::GroupedCountEntry>,
) -> Result<BTreeMap<String, GroupedCount>> {
    let mut grouped_constraints = BTreeMap::new();
    for entry in listed(count, entries, "grouped_constraints")? {
        let mut equals = BTreeMap::new();
        for equal in entry.equals {
            SNAPSHOT.once(equals.insert(SNAPSHOT.required(equal.column, "a group filter's column")?, SNAPSHOT.required(equal.value, "a group filter's value")?).is_none(), "a group filter")?;
        }
        let count = GroupedCount {
            column: SNAPSHOT.required(entry.column, "a grouped count's column")?,
            prefix_bytes: SNAPSHOT.required(said_limits::group_width(entry.width), "how much of a value names its group")?,
            equals,
            valid_at: SNAPSHOT.required(said_limits::valid_at(entry.valid_at), "a grouped count's valid time")?.map(Timestamp),
            n: SNAPSHOT.required(entry.n, "a grouped count's bound")?,
        };
        SNAPSHOT.once(grouped_constraints.insert(SNAPSHOT.required(entry.key, "a grouped count's key")?, count).is_none(), "a grouped count")?;
    }
    Ok(grouped_constraints)
}

fn decode_history_access(raw: i32) -> Result<HistoryAccess> {
    match proto::HistoryAccessKind::try_from(raw) {
        Ok(proto::HistoryAccessKind::HistoryAccessCurrent) => Ok(HistoryAccess::Current),
        Ok(proto::HistoryAccessKind::HistoryAccessArchive) => Ok(HistoryAccess::Archive),
        _ => Err(invalid("A table's history access is unknown")),
    }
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
    Ok(match SNAPSHOT.required(schema.kind, "a table schema's kind")? {
        proto::table_schema_entry::Kind::Open(columns) => TableSchema::Open(decode_fields(columns)?),
        proto::table_schema_entry::Kind::Declared(declared) => TableSchema::Declared(DeclaredSchema::from_parts(
            decode_scalar(SNAPSHOT.required(declared.key, "a declared schema's key")?)?,
            decode_fields(SNAPSHOT.required(declared.columns, "a declared schema's columns")?)?,
        )),
    })
}

/// `fields` as the `rtdb.fold.LogicalFields` message, which rtdb-tx's outcome family carries a declared schema as.
pub fn logical_fields(fields: &StructFields<LogicalType>) -> rtdb_tx_contract::fold::LogicalFields { encode_fields(fields) }

/// The fields `fields` carries, refusing a field named twice.
pub fn logical_fields_of(fields: rtdb_tx_contract::fold::LogicalFields) -> Result<StructFields<LogicalType>> { decode_fields(fields) }

fn encode_fields(fields: &StructFields<LogicalType>) -> rtdb_tx_contract::fold::LogicalFields {
    rtdb_tx_contract::fold::LogicalFields {
        fields: fields.iter().map(|(name, ty)| rtdb_tx_contract::fold::LogicalField {
            name: Some(name.clone()),
            r#type: Some(encode_logical(ty).into()),
        }).collect(),
    }
}

fn decode_fields(fields: rtdb_tx_contract::fold::LogicalFields) -> Result<StructFields<LogicalType>> {
    let mut decoded = StructFields::new();
    for field in fields.fields {
        let name = SNAPSHOT.required(field.name, "a field's name")?;
        let ty = decode_logical(unboxed::<rtdb_tx_contract::fold::LogicalTypeEntry>(SNAPSHOT.required(field.r#type, "a field's type")?))?;
        if decoded.insert(name, ty).is_some() {
            return Err(invalid("A struct names a field twice"));
        }
    }
    Ok(decoded)
}

fn encode_logical(ty: &LogicalType) -> rtdb_tx_contract::fold::LogicalTypeEntry {
    use rtdb_tx_contract::fold::logical_type_entry::Kind;
    let kind = match ty {
        LogicalType::Nothing => Kind::Nothing(rtdb_tx_contract::fold::EmptyType {}),
        LogicalType::Null => Kind::Null(rtdb_tx_contract::fold::EmptyType {}),
        LogicalType::Scalar(scalar) => Kind::Scalar(encode_scalar(scalar)),
        other => encode_logical_compound(other),
    };
    rtdb_tx_contract::fold::LogicalTypeEntry { kind: Some(kind) }
}

fn encode_logical_compound(ty: &LogicalType) -> rtdb_tx_contract::fold::logical_type_entry::Kind {
    use rtdb_tx_contract::fold::logical_type_entry::Kind;
    match ty {
        LogicalType::List { kind, element } => Kind::List(rtdb_tx_contract::fold::ListType {
            kind: Some(encode_list_kind(kind)),
            element: Some(encode_logical(element).into()),
        }.into()),
        LogicalType::Struct(fields) => Kind::Struct(encode_fields(fields).into()),
        LogicalType::Maybe(inner) => Kind::Maybe(encode_logical(inner).into()),
        LogicalType::Union(legs) => Kind::Union(rtdb_tx_contract::fold::UnionType { legs: legs.iter().map(encode_logical).collect() }.into()),
        LogicalType::RunEndEncoded { width, value } => Kind::RunEndEncoded(rtdb_tx_contract::fold::RunEndEncodedType {
            width: Some(encode_run_end_width(*width)),
            value: Some(encode_logical(value).into()),
        }.into()),
        LogicalType::Nothing | LogicalType::Null | LogicalType::Scalar(_) => Kind::Nothing(rtdb_tx_contract::fold::EmptyType {}),
    }
}

fn encode_run_end_width(width: RunEndWidth) -> i32 {
    (match width {
        RunEndWidth::I16 => rtdb_tx_contract::fold::RunEndWidthKind::RunEndWidthI16,
        RunEndWidth::I32 => rtdb_tx_contract::fold::RunEndWidthKind::RunEndWidthI32,
        RunEndWidth::I64 => rtdb_tx_contract::fold::RunEndWidthKind::RunEndWidthI64,
    }) as i32
}

fn decode_logical(ty: rtdb_tx_contract::fold::LogicalTypeEntry) -> Result<LogicalType> {
    use rtdb_tx_contract::fold::logical_type_entry::Kind;
    match SNAPSHOT.required(ty.kind, "a logical type's kind")? {
        Kind::Nothing(_) => Ok(LogicalType::Nothing),
        Kind::Null(_) => Ok(LogicalType::Null),
        Kind::Scalar(scalar) => Ok(LogicalType::Scalar(decode_scalar(scalar)?)),
        other => decode_logical_compound(other),
    }
}

fn decode_logical_compound(kind: rtdb_tx_contract::fold::logical_type_entry::Kind) -> Result<LogicalType> {
    use rtdb_tx_contract::fold::logical_type_entry::Kind;
    Ok(match kind {
        Kind::List(list) => {
            let list = unboxed::<rtdb_tx_contract::fold::ListType>(list);
            LogicalType::List {
                kind: decode_list_kind(SNAPSHOT.required(list.kind, "a list's kind")?)?,
                element: Box::new(decode_logical(unboxed::<rtdb_tx_contract::fold::LogicalTypeEntry>(SNAPSHOT.required(list.element, "a list's element")?))?),
            }
        }
        Kind::Struct(fields) => LogicalType::Struct(decode_fields(unboxed::<rtdb_tx_contract::fold::LogicalFields>(fields))?),
        Kind::Maybe(inner) => LogicalType::Maybe(Box::new(decode_logical(unboxed::<rtdb_tx_contract::fold::LogicalTypeEntry>(inner))?)),
        Kind::Union(union) => decode_logical_union(unboxed::<rtdb_tx_contract::fold::UnionType>(union))?,
        Kind::RunEndEncoded(run) => decode_logical_run_end(unboxed::<rtdb_tx_contract::fold::RunEndEncodedType>(run))?,
        Kind::Nothing(_) => LogicalType::Nothing,
        Kind::Null(_) => LogicalType::Null,
        Kind::Scalar(scalar) => LogicalType::Scalar(decode_scalar(scalar)?),
    })
}

fn decode_logical_union(union: rtdb_tx_contract::fold::UnionType) -> Result<LogicalType> {
    let mut legs = OrderedSet::new();
    for leg in union.legs {
        SNAPSHOT.once(legs.insert(decode_logical(leg)?), "a leg of a union")?;
    }
    Ok(LogicalType::Union(legs))
}

fn decode_logical_run_end(run: rtdb_tx_contract::fold::RunEndEncodedType) -> Result<LogicalType> {
    let width = match rtdb_tx_contract::fold::RunEndWidthKind::try_from(SNAPSHOT.required(run.width, "a run-end width")?) {
        Ok(rtdb_tx_contract::fold::RunEndWidthKind::RunEndWidthI16) => RunEndWidth::I16,
        Ok(rtdb_tx_contract::fold::RunEndWidthKind::RunEndWidthI32) => RunEndWidth::I32,
        Ok(rtdb_tx_contract::fold::RunEndWidthKind::RunEndWidthI64) => RunEndWidth::I64,
        _ => return Err(invalid("A run-end width is unknown")),
    };
    Ok(LogicalType::RunEndEncoded {
        width,
        value: Box::new(decode_logical(unboxed::<rtdb_tx_contract::fold::LogicalTypeEntry>(SNAPSHOT.required(run.value, "a run-end value")?))?),
    })
}

fn encode_list_kind(kind: &ListKind) -> rtdb_tx_contract::fold::ListKindEntry {
    use rtdb_tx_contract::fold::list_kind_entry::Kind;
    rtdb_tx_contract::fold::ListKindEntry {
        kind: Some(match kind {
            ListKind::List => Kind::List(rtdb_tx_contract::fold::EmptyType {}),
            ListKind::Set => Kind::Set(rtdb_tx_contract::fold::EmptyType {}),
            ListKind::Map { sorted } => Kind::MapSorted(*sorted),
            ListKind::FixedSizeList(size) => Kind::FixedSizeList(*size),
            ListKind::TimestampTzRange => Kind::TimestampTzRange(rtdb_tx_contract::fold::EmptyType {}),
        }),
    }
}

fn decode_list_kind(kind: rtdb_tx_contract::fold::ListKindEntry) -> Result<ListKind> {
    use rtdb_tx_contract::fold::list_kind_entry::Kind;
    Ok(match SNAPSHOT.required(kind.kind, "a list kind")? {
        Kind::List(_) => ListKind::List,
        Kind::Set(_) => ListKind::Set,
        Kind::MapSorted(sorted) => ListKind::Map { sorted },
        Kind::FixedSizeList(size) => ListKind::FixedSizeList(size),
        Kind::TimestampTzRange(_) => ListKind::TimestampTzRange,
    })
}

fn encode_scalar(scalar: &ScalarType) -> rtdb_tx_contract::fold::ScalarTypeEntry {
    let kind = encode_scalar_signed(scalar)
        .or_else(|| encode_scalar_unsigned_or_float(scalar))
        .or_else(|| encode_scalar_bytes_or_decimal(scalar))
        .or_else(|| encode_scalar_temporal(scalar))
        .or_else(|| encode_scalar_ids(scalar));
    rtdb_tx_contract::fold::ScalarTypeEntry { kind }
}

fn encode_scalar_signed(scalar: &ScalarType) -> Option<rtdb_tx_contract::fold::scalar_type_entry::Kind> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    let empty = rtdb_tx_contract::fold::EmptyType {};
    Some(match scalar {
        ScalarType::Bool => Kind::Bool(empty),
        ScalarType::I8 => Kind::I8(empty),
        ScalarType::I16 => Kind::I16(empty),
        ScalarType::I32 => Kind::I32(empty),
        ScalarType::I64 => Kind::I64(empty),
        _ => return None,
    })
}

fn encode_scalar_unsigned_or_float(scalar: &ScalarType) -> Option<rtdb_tx_contract::fold::scalar_type_entry::Kind> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    let empty = rtdb_tx_contract::fold::EmptyType {};
    Some(match scalar {
        ScalarType::U8 => Kind::U8(empty),
        ScalarType::U16 => Kind::U16(empty),
        ScalarType::U32 => Kind::U32(empty),
        ScalarType::U64 => Kind::U64(empty),
        ScalarType::F16 => Kind::F16(empty),
        ScalarType::F32 => Kind::F32(empty),
        ScalarType::F64 => Kind::F64(empty),
        _ => return None,
    })
}

fn encode_scalar_bytes_or_decimal(scalar: &ScalarType) -> Option<rtdb_tx_contract::fold::scalar_type_entry::Kind> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    let empty = rtdb_tx_contract::fold::EmptyType {};
    Some(match scalar {
        ScalarType::Utf8 => Kind::Utf8(empty),
        ScalarType::Binary => Kind::Binary(empty),
        ScalarType::FixedSizeBinary(size) => Kind::FixedSizeBinary(*size),
        ScalarType::Decimal { precision, scale, bit_width } => Kind::Decimal(rtdb_tx_contract::fold::DecimalType {
            precision: Some(*precision),
            scale: Some(*scale),
            bit_width: Some(u32::from(*bit_width)),
        }),
        _ => return None,
    })
}

fn encode_scalar_temporal(scalar: &ScalarType) -> Option<rtdb_tx_contract::fold::scalar_type_entry::Kind> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    let empty = rtdb_tx_contract::fold::EmptyType {};
    Some(match scalar {
        ScalarType::DateDay => Kind::DateDay(empty),
        ScalarType::DateMilli => Kind::DateMilli(empty),
        ScalarType::Time { unit, bit_width } => Kind::Time(rtdb_tx_contract::fold::TimeType {
            unit: Some(encode_time_unit(*unit)),
            bit_width: Some(u32::from(*bit_width)),
        }),
        ScalarType::Timestamp { unit, timezone } => Kind::Timestamp(rtdb_tx_contract::fold::TimestampType {
            unit: Some(encode_time_unit(*unit)),
            timezone: timezone.clone(),
        }),
        ScalarType::Duration(unit) => Kind::Duration(encode_time_unit(*unit)),
        ScalarType::Interval(unit) => Kind::Interval(encode_interval_unit(*unit)),
        ScalarType::IntervalMonthDayMicro => Kind::IntervalMonthDayMicro(empty),
        _ => return None,
    })
}

fn encode_scalar_ids(scalar: &ScalarType) -> Option<rtdb_tx_contract::fold::scalar_type_entry::Kind> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    let empty = rtdb_tx_contract::fold::EmptyType {};
    Some(match scalar {
        ScalarType::Keyword => Kind::Keyword(empty),
        ScalarType::Uuid => Kind::Uuid(empty),
        ScalarType::Uri => Kind::Uri(empty),
        ScalarType::Oid => Kind::Oid(empty),
        ScalarType::RegClass => Kind::RegClass(empty),
        ScalarType::RegProc => Kind::RegProc(empty),
        _ => return None,
    })
}

fn encode_interval_unit(unit: IntervalUnit) -> i32 {
    (match unit {
        IntervalUnit::YearMonth => rtdb_tx_contract::fold::IntervalUnitKind::IntervalUnitYearMonth,
        IntervalUnit::DayTime => rtdb_tx_contract::fold::IntervalUnitKind::IntervalUnitDayTime,
        IntervalUnit::MonthDayNano => rtdb_tx_contract::fold::IntervalUnitKind::IntervalUnitMonthDayNano,
    }) as i32
}

fn decode_scalar(scalar: rtdb_tx_contract::fold::ScalarTypeEntry) -> Result<ScalarType> {
    let kind = SNAPSHOT.required(scalar.kind, "a scalar type's kind")?;
    if let Some(decoded) = decode_scalar_numeric(&kind) { return Ok(decoded); }
    if let Some(decoded) = decode_scalar_misc(&kind)? { return Ok(decoded); }
    decode_scalar_temporal_or_decimal(kind)
}

fn decode_scalar_numeric(kind: &rtdb_tx_contract::fold::scalar_type_entry::Kind) -> Option<ScalarType> {
    decode_scalar_signed(kind).or_else(|| decode_scalar_unsigned_or_float(kind))
}

fn decode_scalar_signed(kind: &rtdb_tx_contract::fold::scalar_type_entry::Kind) -> Option<ScalarType> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    Some(match kind {
        Kind::Bool(_) => ScalarType::Bool,
        Kind::I8(_) => ScalarType::I8,
        Kind::I16(_) => ScalarType::I16,
        Kind::I32(_) => ScalarType::I32,
        Kind::I64(_) => ScalarType::I64,
        _ => return None,
    })
}

fn decode_scalar_unsigned_or_float(kind: &rtdb_tx_contract::fold::scalar_type_entry::Kind) -> Option<ScalarType> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    Some(match kind {
        Kind::U8(_) => ScalarType::U8,
        Kind::U16(_) => ScalarType::U16,
        Kind::U32(_) => ScalarType::U32,
        Kind::U64(_) => ScalarType::U64,
        Kind::F16(_) => ScalarType::F16,
        Kind::F32(_) => ScalarType::F32,
        Kind::F64(_) => ScalarType::F64,
        _ => return None,
    })
}

fn decode_scalar_misc(kind: &rtdb_tx_contract::fold::scalar_type_entry::Kind) -> Result<Option<ScalarType>> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    if let Some(decoded) = decode_scalar_bytes_or_ids(kind) { return Ok(Some(decoded)); }
    Ok(Some(match kind {
        Kind::DateDay(_) => ScalarType::DateDay,
        Kind::DateMilli(_) => ScalarType::DateMilli,
        Kind::Duration(unit) => ScalarType::Duration(decode_time_unit(*unit)?),
        Kind::Interval(unit) => ScalarType::Interval(decode_interval_unit(*unit)?),
        Kind::IntervalMonthDayMicro(_) => ScalarType::IntervalMonthDayMicro,
        _ => return Ok(None),
    }))
}

fn decode_scalar_bytes_or_ids(kind: &rtdb_tx_contract::fold::scalar_type_entry::Kind) -> Option<ScalarType> {
    decode_scalar_bytes(kind).or_else(|| decode_scalar_ids(kind))
}

fn decode_scalar_bytes(kind: &rtdb_tx_contract::fold::scalar_type_entry::Kind) -> Option<ScalarType> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    Some(match kind {
        Kind::Utf8(_) => ScalarType::Utf8,
        Kind::Binary(_) => ScalarType::Binary,
        Kind::FixedSizeBinary(size) => ScalarType::FixedSizeBinary(*size),
        _ => return None,
    })
}

fn decode_scalar_ids(kind: &rtdb_tx_contract::fold::scalar_type_entry::Kind) -> Option<ScalarType> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    Some(match kind {
        Kind::Keyword(_) => ScalarType::Keyword,
        Kind::Uuid(_) => ScalarType::Uuid,
        Kind::Uri(_) => ScalarType::Uri,
        Kind::Oid(_) => ScalarType::Oid,
        Kind::RegClass(_) => ScalarType::RegClass,
        Kind::RegProc(_) => ScalarType::RegProc,
        _ => return None,
    })
}

fn decode_interval_unit(unit: i32) -> Result<IntervalUnit> {
    match rtdb_tx_contract::fold::IntervalUnitKind::try_from(unit) {
        Ok(rtdb_tx_contract::fold::IntervalUnitKind::IntervalUnitYearMonth) => Ok(IntervalUnit::YearMonth),
        Ok(rtdb_tx_contract::fold::IntervalUnitKind::IntervalUnitDayTime) => Ok(IntervalUnit::DayTime),
        Ok(rtdb_tx_contract::fold::IntervalUnitKind::IntervalUnitMonthDayNano) => Ok(IntervalUnit::MonthDayNano),
        _ => Err(invalid("An interval unit is unknown")),
    }
}

fn decode_scalar_temporal_or_decimal(kind: rtdb_tx_contract::fold::scalar_type_entry::Kind) -> Result<ScalarType> {
    use rtdb_tx_contract::fold::scalar_type_entry::Kind;
    match kind {
        Kind::Decimal(decimal) => {
            let raw_width = SNAPSHOT.required(decimal.bit_width, "a decimal's width")?;
            let bit_width = snapshots_step::decimal_bit_width_u16(raw_width)
                .ok_or_else(|| invalid("A decimal's width is out of range"))?;
            Ok(ScalarType::Decimal {
                precision: SNAPSHOT.required(decimal.precision, "a decimal's precision")?,
                scale: SNAPSHOT.required(decimal.scale, "a decimal's scale")?,
                bit_width,
            })
        }
        Kind::Time(time) => {
            let raw_width = SNAPSHOT.required(time.bit_width, "a time's width")?;
            let bit_width = snapshots_step::time_bit_width_u8(raw_width)
                .ok_or_else(|| invalid("A time's width is out of range"))?;
            Ok(ScalarType::Time {
                unit: decode_time_unit(SNAPSHOT.required(time.unit, "a time's unit")?)?,
                bit_width,
            })
        }
        Kind::Timestamp(timestamp) => Ok(ScalarType::Timestamp {
            unit: decode_time_unit(SNAPSHOT.required(timestamp.unit, "a timestamp's unit")?)?,
            timezone: timestamp.timezone,
        }),
        _ => Err(invalid("A scalar type's kind is unknown")),
    }
}

fn encode_time_unit(unit: TimeUnit) -> i32 {
    (match unit {
        TimeUnit::Second => rtdb_tx_contract::fold::TimeUnitKind::TimeUnitSecond,
        TimeUnit::Millisecond => rtdb_tx_contract::fold::TimeUnitKind::TimeUnitMillisecond,
        TimeUnit::Microsecond => rtdb_tx_contract::fold::TimeUnitKind::TimeUnitMicrosecond,
        TimeUnit::Nanosecond => rtdb_tx_contract::fold::TimeUnitKind::TimeUnitNanosecond,
    }) as i32
}

fn decode_time_unit(unit: i32) -> Result<TimeUnit> {
    match rtdb_tx_contract::fold::TimeUnitKind::try_from(unit) {
        Ok(rtdb_tx_contract::fold::TimeUnitKind::TimeUnitSecond) => Ok(TimeUnit::Second),
        Ok(rtdb_tx_contract::fold::TimeUnitKind::TimeUnitMillisecond) => Ok(TimeUnit::Millisecond),
        Ok(rtdb_tx_contract::fold::TimeUnitKind::TimeUnitMicrosecond) => Ok(TimeUnit::Microsecond),
        Ok(rtdb_tx_contract::fold::TimeUnitKind::TimeUnitNanosecond) => Ok(TimeUnit::Nanosecond),
        _ => Err(invalid("A time unit is unknown")),
    }
}

/// A recursive protobuf field as its value, whether the generated code boxes it or not.
fn unboxed<T>(value: impl Into<Box<T>>) -> T { *value.into() }

pub(super) fn basis_entry(basis: Basis) -> proto::BasisEntry {
    proto::BasisEntry { database_id: Some(basis.database_id().to_vec()), version: Some(basis.position()) }
}

pub(super) fn basis(entry: Option<proto::BasisEntry>) -> Result<Basis> {
    let entry = SNAPSHOT.required(entry, "a basis")?;
    Ok(Basis::new(SNAPSHOT.fixed::<16>(entry.database_id, "a basis")?, SNAPSHOT.required(entry.version, "a basis version")?))
}

pub(crate) const SNAPSHOT: RecordReader = RecordReader::new(crate::errors::FOLD_INVALID_SNAPSHOT, "A register snapshot");

/// The list that the record counted, or a refusal where entries are missing: a hold, a cap or an open erase that got lost
/// would otherwise bind nobody.
pub(super) fn listed<T>(count: Option<u64>, list: Vec<T>, name: &'static str) -> Result<Vec<T>> {
    whole(name, count, list).map_err(|refused| invalid(format!("A register snapshot's {refused}")))
}

pub(super) fn malformed(error: prost::DecodeError) -> Anomaly { invalid(error.to_string()) }

/// Bytes that are not the message of the section that names them.
pub(super) fn unread(error: rtdb_value::proto_field::FieldError) -> Anomaly { invalid(format!("A section does not decode: {error}")) }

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
            side_indexes: [("search".to_owned(), rtdb_schema_vocab::index_declaration::IndexDeclaration {
                table: TableRef::new("public", "docs"),
                name: "search".into(),
                kind: rtdb_schema_vocab::index_declaration::KindId::literal("vector"),
                columns: vec!["shape".into()],
                partition_columns: vec![],
                generation: 2,
                spec: vec![1, 1, 0, 0, 0, 8],
            })].into(),
            staged_side_indexes: [("body_search".to_owned(), crate::side_index_stage::SideIndexStage::new(rtdb_schema_vocab::index_declaration::IndexDeclaration {
                table: TableRef::new("public", "docs"),
                name: "body_search".into(),
                kind: rtdb_schema_vocab::index_declaration::SEARCH_KIND,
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
            visibility: Some(ScopeTagColumn { column: "label".into() }),
            single_scope_per_tx: true,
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
        let name = TableRef::new("public", "open");
        let open = encode_branch_table(&BranchTable::default());
        assert!(decode_branch_table(&name, open.clone())?.visibility.is_none());
        let silent = proto::BranchTableEntry { visible_by: None, ..open.clone() };
        assert!(decode_branch_table(&name, silent).is_err(), "a table that lost its label column is not open to every reader");
        let uncounted = proto::BranchTableEntry { constraints_count: Some(1), ..open };
        assert!(decode_branch_table(&name, uncounted).is_err(), "a table that lost a constraint does not let every row in");
        Ok(())
    }

    #[test]
    fn lineage_preserves_sparse_valid_times_across_nested_fork_caps() -> Result<()> {
        let mut lineage = Lineage::genesis([1; 16]);
        for cap in [
            ForkCap { at: 5, position: 4, system_time: Timestamp(200), valid_time: Some(Timestamp(-10)) },
            ForkCap { at: 8, position: 6, system_time: Timestamp(300), valid_time: None },
            ForkCap { at: 9, position: 7, system_time: Timestamp(400), valid_time: Some(Timestamp(0)) },
        ] { lineage.caps.add_birth(cap); }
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
        lineage.caps.add_birth(ForkCap { at: 5, position: 4, system_time: Timestamp(200), valid_time: Some(Timestamp(100)) });
        for (cap_index, valid_time) in [(None, Some(50)), (Some(0), None), (Some(1), Some(50)), (Some(0), Some(150))] {
            let mut bytes = lineage.encode()?;
            LineageSnapshotBitemporalExt {
                cap_valid_times: vec![BitemporalCapValidTime { cap_index, valid_time }],
            }.encode(&mut bytes).unwrap();
            proto::LineageSnapshot { cap_valid_times_count: Some(2), ..Default::default() }.encode(&mut bytes).unwrap();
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
        assert!(Lineage::try_decode(&missing.encode_to_vec()).is_err(), "fewer entries than the record counted");
        missing.evicted_restore_count = Some(1);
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
    fn a_fork_pin_and_a_leg_of_a_union_are_named_once() {
        let mut lineage = Lineage::genesis([1; 16]);
        lineage.fork_pins.pin_fork([9; 16], PinnedRoot { at: Lsn(4), root: [8; 32] }).unwrap();
        let mut stored = proto::LineageSnapshot::decode(lineage.encode().unwrap().as_slice()).unwrap();
        assert!(Lineage::try_decode(&stored.encode_to_vec()).is_ok());
        stored.fork_pins.push(stored.fork_pins[0].clone());
        stored.fork_pins_count = Some(2);
        assert!(Lineage::try_decode(&stored.encode_to_vec()).is_err());
        // A pin that got lost holds nothing for its fork, so the record is refused.
        stored.fork_pins.clear();
        assert!(Lineage::try_decode(&stored.encode_to_vec()).is_err());

        let leg = encode_logical(&LogicalType::Null);
        let union = |legs| rtdb_tx_contract::fold::LogicalTypeEntry {
            kind: Some(rtdb_tx_contract::fold::logical_type_entry::Kind::Union(rtdb_tx_contract::fold::UnionType { legs }.into())),
        };
        assert!(decode_logical(union(vec![leg.clone()])).is_ok());
        assert!(decode_logical(union(vec![leg.clone(), leg])).is_err());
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
            let snapshot = proto::ErasureSnapshot {
                deadlines_count: Some(counted(&deadlines)), held_copies_count: Some(0), deadlines, ..Default::default()
            };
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
        }, 4, Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(20))), rtdb_history::history_pin::PinLimits { read: 8, durable: 8, system: 8 })?;
        let hold = ScopedHold {
            id: [8; 16], owner: [7; 32], basis: Basis::new([1; 16], 2), valid_at: Timestamp(5), expires_at: ExpiresAt(Timestamp(50)),
            publication: PublicationAddress { table: 3, iid: Iid([4; 16]) }, publication_written: WrittenAt(Basis::new([1; 16], 1)),
        };
        retention.scoped.insert((hold.owner, hold.id), HeldScope { hold, floor: HoldFloor(Timestamp(1)) });
        let decoded = Retention::try_decode(&retention.encode()?)?;
        assert_eq!((decoded.scoped, decoded.pins, decoded.window_micros), (retention.scoped.clone(), retention.pins.clone(), retention.window_micros));
        assert_eq!(decoded.refused, retention.refused);
        assert_eq!(decoded.closed, retention.closed);

        let mut erasure = Erasure::default();
        let entry = OpenEntry { start: 4, deadline: 400, observation: Observation::Admitted(100) };
        erasure.open = Arc::new(OpenErases::restored(Some(2), vec![entry]).unwrap());
        erasure.record_lineage_masks(Version(11), &[([5; 16], 7)]);
        for (at, step) in [(5, HeldCopiesStep::Written { copies: 2 }), (6, HeldCopiesStep::Finished { copies: 2 })] {
            erasure.held_copies.step(at, [6; 32], step)?;
        }
        erasure.held_copies.step(9, [7; 32], HeldCopiesStep::Written { copies: 3 })?;
        erasure.held_copies.step(10, [7; 32], HeldCopiesStep::Removed { part: 0, more: true })?;
        let decoded = Erasure::try_decode(&erasure.encode()?)?;
        assert_eq!(decoded.held_copies, erasure.held_copies);
        assert_eq!((decoded.open, decoded.applied_lineage_erases),
            (erasure.open.clone(), erasure.applied_lineage_erases.clone()));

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
            closed_pins_count: Some(rtdb_history::history_pin::MAX_CLOSED_PINS as u64 + 1),
            scoped_count: Some(0), pins_count: Some(0), refused_pin_requests_count: Some(0),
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
