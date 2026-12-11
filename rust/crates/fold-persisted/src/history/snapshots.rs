//! One protobuf snapshot section per installed index register (Pass B §3.4): the head witness, lineage, definitions,
//! retention, erasure and catalog registers each encode and decode their own state, refusing any absent required field.

use std::{collections::BTreeMap, sync::Arc};

use crate::catalog::publish::ForkEdge;
use prost::Message;
use rtdb_keys::names::LineageId;
use rtdb_fold_core::ancestry::Ancestor;
use rtdb_value::schema::{Ancestor as SchemaAncestor, Schema, SchemaId};
use rtdb_history::lineage::{RestoreMark, fork_pins::{ForkPins, PinnedRoot}, restore::RestoreScopeChange};
use rtdb_value::{
    coord::{Cut as Basis, SpaceId, TimedCut, Version},
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType, TimeUnit},
    ordered::{OrderedSet, StructFields},
    timestamp::Timestamp,
};

use {
    crate::{meta::{BranchTable, Carried, CountRange, Defined, ForkCap, GroupedCount, HistoryAccess, IndexDefinition, Map}, proto, schemas::{CATALOG_HEAD_SNAPSHOT_ID, CATALOG_HEAD_SNAPSHOT_NAME, DEFINITIONS_SNAPSHOT_ID, DEFINITIONS_SNAPSHOT_NAME, ERASURE_SNAPSHOT_ID, ERASURE_SNAPSHOT_NAME, HEAD_CUT_SNAPSHOT_ID, HEAD_CUT_SNAPSHOT_NAME, HEAD_WITNESS_SNAPSHOT_ID, HEAD_WITNESS_SNAPSHOT_NAME, LINEAGE_SNAPSHOT_ID, LINEAGE_SNAPSHOT_NAME, RETENTION_SNAPSHOT_ID, RETENTION_SNAPSHOT_NAME}, scoped_hold::{PublicationAddress, ScopedHold}, sections::{FlushCut, Punctured, RootPublish}},
    rtdb_value::labels::Visibility,
};

use rtdb_history::history_pin::HeldPin;

use super::{DeclaredSchema, Definitions, Erasure, HeldScope, Lineage, Restore, Retention, TableSchema};

/// The cut of an index head: the last transaction it folded. A root image records it beside the register snapshots,
/// so the head restored from the image stands where the head that wrote it stood.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadCut(pub TimedCut);

impl Schema for HeadCut {
    const NAME: &'static str = HEAD_CUT_SNAPSHOT_NAME;
    const ID: SchemaId = HEAD_CUT_SNAPSHOT_ID;
    const ANCESTORS: &'static [SchemaAncestor<Self>] = &[SchemaAncestor {
        id: crate::schemas::NAMED_HEAD_CUT_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }, SchemaAncestor {
        id: crate::schemas::UNSETTLED_HEAD_CUT_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::HeadCutSnapshot { basis: Some(basis_entry(self.0.basis)), system_time: Some(self.0.system_time.0) }.encode_to_vec())
    }

    /// Refuses any absent field.
    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::HeadCutSnapshot::decode(bytes).map_err(malformed)?;
        Ok(Self(TimedCut {
            basis: basis(snapshot.basis)?,
            system_time: Timestamp(required(snapshot.system_time, "the head's system time")?),
        }))
    }
}

/// The keeper-witnessed lower bound on now an index head has folded: what a pin's expiry is judged against.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HeadWitness(pub Option<Timestamp>);

impl HeadWitness {
    /// The witnessed bound never falls.
    pub(crate) fn witness(&mut self, lo: Timestamp) {
        self.0 = Some(self.0.map_or(lo, |folded| folded.max(lo)));
    }
}

impl Schema for HeadWitness {
    const NAME: &'static str = HEAD_WITNESS_SNAPSHOT_NAME;
    const ID: SchemaId = HEAD_WITNESS_SNAPSHOT_ID;
    const ANCESTORS: &'static [SchemaAncestor<Self>] = &[SchemaAncestor {
        id: crate::schemas::NAMED_HEAD_WITNESS_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }, SchemaAncestor {
        id: crate::schemas::UNSETTLED_HEAD_WITNESS_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::HeadWitnessSnapshot { witnessed_lo: self.0.map(|lo| lo.0) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::HeadWitnessSnapshot::decode(bytes).map_err(malformed)?;
        Ok(Self(snapshot.witnessed_lo.map(Timestamp)))
    }
}

/// The catalog register of an index head: the flush cut awaiting its root, the last root published and the erase
/// punctures folded so far.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatalogHead {
    pub(crate) punctured: Vec<Punctured>,
    pub(crate) pending_flush_cut: Option<FlushCut>,
    pub(crate) last_root_publish: Option<crate::catalog::publish::RootPublish>,
}

impl CatalogHead {
    pub fn punctured(&self) -> &[Punctured] { &self.punctured }

    pub fn pending_flush_cut(&self) -> Option<FlushCut> { self.pending_flush_cut }

    pub fn last_root_publish(&self) -> Option<&crate::catalog::publish::RootPublish> { self.last_root_publish.as_ref() }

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
    const ANCESTORS: &'static [SchemaAncestor<Self>] = &[SchemaAncestor {
        id: crate::schemas::NAMED_CATALOG_HEAD_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }, SchemaAncestor {
        id: crate::schemas::UNSETTLED_CATALOG_HEAD_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }];

    fn encode(&self) -> Result<Vec<u8>> {
        let last_root_publish = self.last_root_publish.as_ref()
            .map(|root| RootPublish(root.clone()).to_proto())
            .transpose()?;
        Ok(proto::CatalogHeadSnapshot {
            punctured: self.punctured.iter().map(|entry| proto::Punctured {
                issuer: Some(entry.issuer.0.to_vec()),
                erase: Some(entry.erase.0),
            }).collect(),
            pending_flush_cut: self.pending_flush_cut.as_ref().map(FlushCut::to_proto),
            last_root_publish,
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::CatalogHeadSnapshot::decode(bytes).map_err(malformed)?;
        Ok(Self {
            punctured: snapshot.punctured.into_iter().map(Punctured::try_from).collect::<Result<_>>()?,
            pending_flush_cut: snapshot.pending_flush_cut.map(FlushCut::try_from).transpose()?,
            last_root_publish: snapshot.last_root_publish.map(|root| Ok::<_, Anomaly>(RootPublish::try_from(root)?.0)).transpose()?,
        })
    }
}

impl Schema for Lineage {
    const NAME: &'static str = LINEAGE_SNAPSHOT_NAME;
    const ID: SchemaId = LINEAGE_SNAPSHOT_ID;
    const ANCESTORS: &'static [SchemaAncestor<Self>] = &[SchemaAncestor {
        id: crate::schemas::NAMED_LINEAGE_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }, SchemaAncestor {
        id: crate::schemas::UNSETTLED_LINEAGE_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::LineageSnapshot {
            id: Some(self.id.0.to_vec()),
            edge: self.edge.map(|edge| proto::ForkEdgeEntry {
                predecessor: Some(edge.predecessor.0.to_vec()),
                through: Some(edge.through.0),
                evidence: Some(edge.evidence.to_vec()),
            }),
            depth: Some(self.depth),
            succeeds_loss: self.succeeds_loss.map(|lost| lost.to_vec()),
            ancestors: self.ancestors.iter().map(|ancestor| proto::AncestorEntry {
                database_id: Some(ancestor.database_id.to_vec()),
                forked_at: Some(ancestor.forked_at),
            }).collect(),
            caps: self.caps.iter().map(|cap| proto::ForkCapEntry {
                at: Some(cap.at),
                position: Some(cap.position),
                system_time: Some(cap.system_time.0),
            }).collect(),
            fork_pins: self.fork_pins.fork_pins().map(|(child, pin)| proto::PinnedForkEntry {
                child: Some(child.to_vec()),
                at: Some(pin.at),
                root: Some(pin.root.to_vec()),
            }).collect(),
            restores: self.restores.iter().map(encode_restore).collect::<Result<_>>()?,
            evicted_restore: self.evicted_restore.map(|mark| proto::RestoreMarkEntry {
                position: Some(mark.position),
                cap: Some(mark.cap.0),
                at: Some(mark.at),
            }),
            kept_names: self.kept_names.iter().map(|(child, name)| proto::KeptNameEntry {
                child: Some(child.to_vec()),
                name: Some(name.clone()),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::LineageSnapshot::decode(bytes).map_err(malformed)?;
        let mut fork_pins = ForkPins::default();
        for pin in snapshot.fork_pins {
            let child = id16(pin.child, "a pinned fork's child")?;
            fork_pins.pin_fork(child, PinnedRoot { at: required(pin.at, "a pinned fork's position")?, root: id32(pin.root, "a pinned fork's root")? })?;
        }
        let mut kept_names = Map::new();
        for kept in snapshot.kept_names {
            if kept_names.insert(id16(kept.child, "a kept fork")?, required(kept.name, "a kept fork's name")?).is_some() {
                return Err(invalid("A lineage snapshot names a kept fork twice"));
            }
        }
        Ok(Self {
            id: LineageId(id16(snapshot.id, "the lineage id")?),
            edge: snapshot.edge.map(|edge| Ok::<_, Anomaly>(ForkEdge {
                predecessor: SpaceId(id32(edge.predecessor, "a fork edge's predecessor")?),
                through: Version(required(edge.through, "a fork edge's position")?),
                evidence: id32(edge.evidence, "a fork edge's evidence")?,
            })).transpose()?,
            depth: required(snapshot.depth, "the fork depth")?,
            succeeds_loss: snapshot.succeeds_loss.map(|lost| id16(Some(lost), "the lost predecessor")).transpose()?,
            ancestors: snapshot.ancestors.into_iter().map(|ancestor| Ok(Ancestor {
                database_id: id16(ancestor.database_id, "an ancestor")?,
                forked_at: required(ancestor.forked_at, "an ancestor's fork position")?,
            })).collect::<Result<_>>()?,
            caps: snapshot.caps.into_iter().map(|cap| Ok(ForkCap {
                at: required(cap.at, "a fork cap's position")?,
                position: required(cap.position, "a fork cap's cut")?,
                system_time: Timestamp(required(cap.system_time, "a fork cap's time")?),
            })).collect::<Result<_>>()?,
            fork_pins,
            restores: snapshot.restores.into_iter().map(decode_restore).collect::<Result<_>>()?,
            evicted_restore: snapshot.evicted_restore.map(|mark| Ok::<_, Anomaly>(RestoreMark {
                position: required(mark.position, "an evicted restore's position")?,
                cap: Timestamp(required(mark.cap, "an evicted restore's cap")?),
                at: required(mark.at, "an evicted restore's marker")?,
            })).transpose()?,
            kept_names,
        })
    }
}

fn encode_restore(restore: &Restore) -> Result<proto::RestoreEntry> {
    Ok(proto::RestoreEntry {
        position: Some(restore.position),
        cap: Some(restore.cap.0),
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
    const ANCESTORS: &'static [SchemaAncestor<Self>] = &[SchemaAncestor {
        id: crate::schemas::NAMED_RETENTION_SNAPSHOT_ID, decode_and_upgrade: Self::decode_named,
    }, SchemaAncestor {
        id: crate::schemas::UNSETTLED_RETENTION_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }];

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
            }).collect(),
            window_micros: Some(self.window_micros),
            raised_position: self.raised.map(|raised| raised.position),
            raised_time: self.raised.map(|raised| raised.time.0),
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
            let held = HeldPin {
                time: Timestamp(required(pin.time, "a pin's time")?),
                expires: Timestamp(required(pin.expires, "a pin's expiry")?),
                at: pin.original_at,
                after: pin.after,
                cursor_started: pin.cursor_started_at_micros.map(Timestamp),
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
        Ok(Self { scoped, pins, window_micros: required(snapshot.window_micros, "the history window")?, raised })
    }
}

impl Retention {
    fn decode_named(bytes: &[u8]) -> Result<Self> {
        let snapshot = Self::try_decode(bytes)?;
        if snapshot.pins.values().any(|pin| pin.cursor_started.is_some()) {
            return Err(invalid("The named pin snapshot schema cannot encode a cursor enrollment"));
        }
        Ok(snapshot)
    }
}

impl Schema for Erasure {
    const NAME: &'static str = ERASURE_SNAPSHOT_NAME;
    const ID: SchemaId = ERASURE_SNAPSHOT_ID;
    const ANCESTORS: &'static [SchemaAncestor<Self>] = &[SchemaAncestor {
        id: crate::schemas::NAMED_ERASURE_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }, SchemaAncestor {
        id: crate::schemas::UNSETTLED_ERASURE_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::ErasureSnapshot {
            deadlines: self.deadlines.iter().map(|(at, due)| proto::EraseDeadlineEntry {
                at: Some(*at),
                deadline: Some(due.deadline.0),
                admitted: Some(due.admitted.0),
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
            }).chain(self.absorbed_counts.iter().map(|((key, place, shard, version, (time, at)), rows)| proto::erasure_snapshot::KeptCount {
                schema: Some(key.table.schema.clone()), table: Some(key.table.table.clone()),
                generation: Some(key.generation), projection: Some(key.identity.to_vec()),
                place: Some(place.clone()), time: Some(time.0), admitted_version: Some(*at), rows: Some(*rows),
                origin_shard: Some(*shard), origin_version: Some(*version),
            })).collect(),
            settled_events: self.settled_events.iter().map(|((key, place, event), (time, at))| proto::erasure_snapshot::SettledEvent {
                schema: key.table.schema.clone(), table: key.table.table.clone(), generation: key.generation,
                projection: key.identity.to_vec(), place: place.clone(), event: event.to_vec(), time: time.0, admitted_version: Some(*at),
            }).collect(),
            settled_corrections: self.settled_corrections.iter().map(|((version, owner), time)| proto::erasure_snapshot::SettledCorrection {
                version: *version, owner: *owner, time: time.0,
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::ErasureSnapshot::decode(bytes).map_err(malformed)?;
        let mut deadlines = Map::new();
        for entry in snapshot.deadlines {
            let at = required(entry.at, "an erase's position")?;
            let deadline = Timestamp(required(entry.deadline, "an erase's deadline")?);
            // An entry recorded before admission times were kept was stamped under the default bound, the only one there was.
            let admitted = entry.admitted.map_or_else(
                || Timestamp(deadline.0.saturating_sub(i64::try_from(rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX))),
                Timestamp,
            );
            if deadlines.insert(at, crate::history::erasure::Due { deadline, admitted }).is_some() {
                return Err(invalid("An erasure snapshot names an erase twice"));
            }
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
        let mut absorbed_counts = Map::new();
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
            let repeated = match (count.origin_shard, count.origin_version) {
                (None, None) => kept_counts.insert((key, place, at), rows).is_some(),
                (Some(shard), Some(version)) => absorbed_counts.insert((key, place, shard, version, at), rows).is_some(),
                _ => return Err(invalid("An absorbed kept count names its origin shard and its Place version, or neither")),
            };
            if rows == 0 || repeated {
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
            deadlines, closed_through: snapshot.closed_through, applied_lineage_erases, kept_counts, absorbed_counts, settled_events,
            settled_corrections,
        })
    }
}

impl Schema for Definitions {
    const NAME: &'static str = DEFINITIONS_SNAPSHOT_NAME;
    const ID: SchemaId = DEFINITIONS_SNAPSHOT_ID;
    const ANCESTORS: &'static [SchemaAncestor<Self>] = &[SchemaAncestor {
        id: crate::schemas::NAMED_DEFINITIONS_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }, SchemaAncestor {
        id: crate::schemas::UNSETTLED_DEFINITIONS_SNAPSHOT_ID, decode_and_upgrade: Self::try_decode,
    }];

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
            if history.is_empty() || !history.windows(2).all(|pair| pair[0].basis <= pair[1].basis) {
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
        staged_side_indexes: table.staged_side_indexes.iter().map(encode_index).collect(),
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
    }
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
    let staged_side_indexes = decode_indexes(table.staged_side_indexes)?;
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

pub(super) fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SNAPSHOT, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::TimedCut;

    use super::super::{KeptFork, RestoreRecord};

    #[test]
    fn checkpoint_registers_read_the_pre_cursor_retention_descriptor() -> Result<()> {
        use crate::schemas::{
            NAMED_CATALOG_HEAD_SNAPSHOT_ID, NAMED_DEFINITIONS_SNAPSHOT_ID, NAMED_ERASURE_SNAPSHOT_ID,
            NAMED_HEAD_CUT_SNAPSHOT_ID, NAMED_HEAD_WITNESS_SNAPSHOT_ID, NAMED_LINEAGE_SNAPSHOT_ID,
            NAMED_RETENTION_SNAPSHOT_ID,
        };
        use rtdb_value::schema::Framed;

        assert!(CatalogHead::reads(NAMED_CATALOG_HEAD_SNAPSHOT_ID));
        assert!(Definitions::reads(NAMED_DEFINITIONS_SNAPSHOT_ID));
        assert!(Erasure::reads(NAMED_ERASURE_SNAPSHOT_ID));
        assert!(HeadCut::reads(NAMED_HEAD_CUT_SNAPSHOT_ID));
        assert!(HeadWitness::reads(NAMED_HEAD_WITNESS_SNAPSHOT_ID));
        assert!(Lineage::reads(NAMED_LINEAGE_SNAPSHOT_ID));
        assert_ne!(Retention::ID, NAMED_RETENTION_SNAPSHOT_ID);
        let mut retention = Retention::default();
        let held = HeldPin { time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: Some(2), cursor_started: None };
        retention.apply_pin("nightly".into(), held, None, 2)?;
        let old = |bytes| Framed::from_parts(Retention::NAME.into(), NAMED_RETENTION_SNAPSHOT_ID, bytes);
        assert_eq!(old(retention.encode()?).decode::<Retention>()?.pins.get("nightly"), Some(&held));

        let window = rtdb_history::history_pin::CursorPinWindow::starting(Timestamp(20), Some(Timestamp(10)))?;
        retention.apply_cursor_pin("cursor".into(), HeldPin {
            time: Timestamp(10), expires: window.expires, at: Some(4), after: Some(3), cursor_started: Some(Timestamp(20)),
        }, 4, Some(Timestamp(20)), 2)?;
        assert!(old(retention.encode()?).decode::<Retention>().is_err());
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
            staged_side_indexes: [("body_search".to_owned(), rtdb_format::derived::IndexDeclaration {
                table: TableRef::new("public", "docs"),
                name: "body_search".into(),
                kind: crate::index::sql::SEARCH_KIND,
                columns: vec!["body".into()],
                partition_columns: vec![],
                generation: 4,
                spec: rtdb_text::spec::SearchSpec::named("simple", false).unwrap().encode(),
            })].into(),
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
    fn lineage_round_trips_its_edge_caps_pins_restores_and_kept_names() -> Result<()> {
        let mut lineage = Lineage::genesis([1; 16]);
        lineage.edge = Some(ForkEdge { predecessor: SpaceId([3; 32]), through: Version(2), evidence: [4; 32] });
        lineage.depth = 1;
        lineage.ancestors.push(Ancestor { database_id: [5; 16], forked_at: 2 });
        lineage.restore(RestoreRecord {
            position: 3, cap: Timestamp(300), at: 10, through: 9, root: [9; 32],
            kept: Some(KeptFork { child: [2; 16], name: "kept".into() }), scope_change: None, previous_marker: None,
        })?;
        let decoded = Lineage::try_decode(&lineage.encode()?)?;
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

    #[test]
    fn retention_erasure_witness_and_catalog_round_trip() -> Result<()> {
        let mut retention = Retention::default();
        retention.set_window(60_000_000)?;
        retention.apply_pin("nightly".into(), HeldPin { time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: Some(1), cursor_started: None }, None, 8)?;
        let window = rtdb_history::history_pin::CursorPinWindow::starting(Timestamp(20), Some(Timestamp(10)))?;
        retention.apply_cursor_pin("cursor".into(), HeldPin {
            time: Timestamp(10), expires: window.expires, at: Some(4), after: Some(3), cursor_started: Some(Timestamp(20)),
        }, 4, Some(Timestamp(20)), 8)?;
        let hold = ScopedHold {
            id: [8; 16], owner: [7; 32], basis: Basis::new([1; 16], 2), valid_at: Timestamp(5), expires_at: Timestamp(50),
            publication: PublicationAddress { table: 3, iid: Iid([4; 16]) }, publication_written: Basis::new([1; 16], 1),
        };
        retention.scoped.insert((hold.owner, hold.id), HeldScope { hold, floor: Timestamp(1) });
        let decoded = Retention::try_decode(&retention.encode()?)?;
        assert_eq!((decoded.scoped, decoded.pins, decoded.window_micros), (retention.scoped.clone(), retention.pins.clone(), retention.window_micros));

        let mut erasure = Erasure::default();
        erasure.deadlines.insert(4, crate::history::erasure::Due { deadline: Timestamp(400), admitted: Timestamp(100) });
        erasure.closed_through = Some(2);
        erasure.record_lineage_masks(Version(11), &[([5; 16], 7)]);
        let decoded = Erasure::try_decode(&erasure.encode()?)?;
        assert_eq!((decoded.deadlines, decoded.closed_through, decoded.applied_lineage_erases),
            (erasure.deadlines.clone(), erasure.closed_through, erasure.applied_lineage_erases.clone()));

        let witness = HeadWitness(Some(Timestamp(800)));
        assert_eq!(HeadWitness::try_decode(&witness.encode()?)?, witness);
        let cut = HeadCut(TimedCut { basis: Basis::new([1; 16], 9), system_time: Timestamp(900) });
        assert_eq!(HeadCut::try_decode(&cut.encode()?)?, cut);
        assert!(HeadCut::try_decode(&proto::HeadCutSnapshot { basis: Some(basis_entry(cut.0.basis)), system_time: None }.encode_to_vec()).is_err(),
            "a head cut without its system time is refused");
        let mut catalog = CatalogHead::default();
        catalog.puncture(Punctured { issuer: rtdb_value::coord::DatabaseId([1; 16]), erase: rtdb_value::coord::Version(2) });
        assert_eq!(CatalogHead::try_decode(&catalog.encode()?)?, catalog);
        Ok(())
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
