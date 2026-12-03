//! The bounded catalog fold (3-storage-engine §2.8): per table, the live files, the lifetime of every file not yet
//! `Removed`, and scalars in place of the applied-publication and erasure lists.

use std::sync::Arc;

use imbl::OrdMap;
use rtdb_format::{PublishRecord, log::proto::publication};
use rtdb_trie::metadata::{FileClass, FileMeta};
use rtdb_types::{Result, TableRef, kernel::{EraseScope, ObjectName, Pos, Publication}};

/// When a file was admitted, the lowest position of the rows it may hold, and, once an applied publication consumed
/// it, when it stopped being live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Life {
    pub admitted: Pos,
    pub removed: Option<Pos>,
    pub first: Pos,
}

/// A live file: the descriptor it was published with, and the catalog's view of it, projected from that descriptor.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveFile {
    meta: FileMeta,
    descriptor: Arc<publication::File>,
}

impl LiveFile {
    pub fn new(descriptor: publication::File) -> Result<Self> {
        Ok(Self { meta: rtdb_format::file_meta(&descriptor)?, descriptor: Arc::new(descriptor) })
    }
    pub fn meta(&self) -> &FileMeta { &self.meta }
    pub fn descriptor(&self) -> &Arc<publication::File> { &self.descriptor }
}

/// The `live` and `life` entries of one IID partition prefix of a table: the unit a catalog leaf page holds.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Leaf {
    pub live: OrdMap<ObjectName, LiveFile>,
    pub life: OrdMap<ObjectName, Life>,
}

impl Leaf {
    pub fn is_empty(&self) -> bool { self.live.is_empty() && self.life.is_empty() }
}

/// `TableCat := { live, life, flushed, last_write, last_erase, floor, retired }`, with `live` and `life` partitioned into
/// leaves by IID partition prefix.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableCat {
    pub leaves: OrdMap<Vec<u8>, Arc<Leaf>>,
    pub flushed: Pos,
    pub last_write: Pos,
    pub last_erase: Option<Pos>,
    pub floor: Pos,
    pub retired: Option<Pos>,
}

/// The outcome of deciding a publication against a table's catalog.
/// Every variant other than `Applied` leaves the catalog unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Applied,
    AlreadyApplied,
    TableRetired,
    Empty,
    BaseNotBeforePublication,
    InputNotLive(ObjectName),
    OutputNotFresh(ObjectName),
    TailMismatch,
    InvalidErasureWitness(Pos),
    ErasedSincePlan(Pos),
    MarkerAboveFloor,
    IncompleteBelow(ObjectName),
    /// A `Removed` record names a file that is still live.
    RemovedLive(ObjectName),
    /// The table's leaf pages are not resident: load them with `BoundedCatalog::tries` first.
    NotResident(TableRef),
}

/// A catalog event that was not applied; the catalog is unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogRefusal(pub Decision);

/// What the catalog folds. `Publish` carries the record as journalled, with the descriptor of each output, because a
/// kernel output names only the object and its digest.
#[derive(Clone, Debug, PartialEq)]
pub enum CatalogEvent {
    Publish(PublishRecord),
    Removed(Vec<ObjectName>),
    BatchTouch { tables: Vec<TableRef>, at: Pos },
    Erase { scope: EraseScope, at: Pos },
    Floor(Pos),
    Retire { table: TableRef },
}

impl TableCat {
    pub fn live(&self) -> impl Iterator<Item = &FileMeta> { self.live_files().map(LiveFile::meta) }
    pub fn live_files(&self) -> impl Iterator<Item = &LiveFile> { self.leaves.values().flat_map(|leaf| leaf.live.values()) }
    pub fn life(&self) -> impl Iterator<Item = (&ObjectName, &Life)> { self.leaves.values().flat_map(|leaf| leaf.life.iter()) }
    pub fn live_file(&self, name: &ObjectName) -> Option<&FileMeta> { self.leaves.values().find_map(|leaf| leaf.live.get(name)).map(LiveFile::meta) }
    pub fn life_of(&self, name: &ObjectName) -> Option<&Life> { self.leaves.values().find_map(|leaf| leaf.life.get(name)) }
    pub fn l0_count(&self) -> u32 {
        self.live().filter(|file| file.class == FileClass::L0).count().try_into().unwrap_or(u32::MAX)
    }

    fn might_cover_below(&self, file: &FileMeta, bound: Pos) -> bool {
        self.life_of(&file.object.name).is_some_and(|life| life.first <= bound)
    }
    /// Files consumed by a publication but not yet `Removed`: the second term of CB-4's bound.
    pub fn retiring(&self) -> usize { self.life().filter(|(_, life)| life.removed.is_some()).count() }

    pub fn decide(&self, at: Pos, p: &Publication) -> Decision {
        if self.retired.is_some() { return Decision::TableRetired; }
        let output_names: Vec<_> = p.outputs.iter().map(|output| output.name).collect();
        if !output_names.is_empty() && output_names.iter().all(|name| self.life_of(name).is_some())
            && p.inputs.iter().all(|input| self.life_of(input).is_some_and(|life| life.removed.is_some()))
        {
            return Decision::AlreadyApplied;
        }
        if p.inputs.is_empty() && p.tail.is_none() { return Decision::Empty; }
        if at <= p.base { return Decision::BaseNotBeforePublication; }
        if let Some(input) = p.inputs.iter().find(|input| {
            self.live_file(input).is_none() || self.life_of(input).is_none_or(|life| life.admitted > p.base)
        }) {
            return Decision::InputNotLive(*input);
        }
        let mut seen = std::collections::BTreeSet::new();
        if let Some(name) = output_names.iter().find(|name| self.life_of(name).is_some() || !seen.insert(**name)) {
            return Decision::OutputNotFresh(*name);
        }
        if let Some((lo, hi)) = p.tail && !(lo == self.flushed && lo < hi && hi < at) {
            return Decision::TailMismatch;
        }
        if let Some(witness) = p.absorbs_erase && (at <= witness || self.last_erase.is_none_or(|erase| witness > erase)) {
            return Decision::InvalidErasureWitness(witness);
        }
        if let Some(erase) = self.last_erase && p.base < erase && p.absorbs_erase.is_none_or(|witness| witness < erase) {
            return Decision::ErasedSincePlan(erase);
        }
        if let Some(prune) = p.drop_markers_below {
            if !(prune <= self.floor && prune <= self.flushed) { return Decision::MarkerAboveFloor; }
            if let Some(name) = self.live().filter(|file| !p.inputs.contains(&file.object.name) && self.might_cover_below(file, prune))
                .map(|file| file.object.name).min()
            {
                return Decision::IncompleteBelow(name);
            }
        }
        Decision::Applied
    }

    pub fn publish(&self, at: Pos, record: &PublishRecord) -> std::result::Result<Self, CatalogRefusal> {
        let p = record.publication();
        match self.decide(at, p) {
            Decision::Applied => {}
            other => return Err(CatalogRefusal(other)),
        }
        let first = p.inputs.iter().filter_map(|input| self.life_of(input)).map(|life| life.first)
            .chain(p.tail.map(|(lo, _)| Pos(lo.0.saturating_add(1)))).min().unwrap_or(at);
        let mut next = self.clone();
        for input in &p.inputs {
            next.edit_leaf_of(input, |leaf| {
                leaf.live.remove(input);
                if let Some(life) = leaf.life.get_mut(input) && life.removed.is_none() { life.removed = Some(at); }
            });
        }
        for (file, descriptor) in record.files().iter().zip(&record.wire().outputs) {
            let leaf = Arc::make_mut(next.leaves.entry(file.part.clone()).or_default());
            leaf.life.insert(file.object.name, Life { admitted: at, removed: None, first });
            leaf.live.insert(file.object.name, LiveFile { meta: file.clone(), descriptor: Arc::new(descriptor.clone()) });
        }
        if let Some((_, hi)) = p.tail { next.flushed = hi; }
        Ok(next)
    }

    /// CB-1: refuses `RemovedLive` if any name is live; otherwise forgets the lifetimes of `names`.
    pub fn remove(&self, names: &[ObjectName]) -> std::result::Result<Self, CatalogRefusal> {
        if let Some(name) = names.iter().find(|name| self.live_file(name).is_some()) {
            return Err(CatalogRefusal(Decision::RemovedLive(*name)));
        }
        let mut next = self.clone();
        for name in names { next.edit_leaf_of(name, |leaf| { leaf.life.remove(name); }); }
        Ok(next)
    }

    pub fn retire(&self, at: Pos) -> Self {
        if self.retired.is_some() { return self.clone(); }
        let mut next = self.clone();
        for leaf in next.leaves.values_mut() {
            let leaf = Arc::make_mut(leaf);
            leaf.live.clear();
            for life in leaf.life.values_mut() { if life.removed.is_none() { life.removed = Some(at); } }
        }
        next.retired = Some(at);
        next
    }

    fn edit_leaf_of(&mut self, name: &ObjectName, edit: impl FnOnce(&mut Leaf)) {
        let Some(prefix) = self.leaves.iter().find(|(_, leaf)| leaf.life.contains_key(name) || leaf.live.contains_key(name))
            .map(|(prefix, _)| prefix.clone()) else { return; };
        let leaf = self.leaves.get_mut(&prefix).expect("located leaf");
        edit(Arc::make_mut(leaf));
        if leaf.is_empty() { self.leaves.remove(&prefix); }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_types::kernel::{Incarnation, ObjectRef};

    use super::*;

    fn name(seq: u64) -> ObjectName { ObjectName { incarnation: Incarnation([7; 32]), seq } }
    fn object(seq: u64) -> ObjectRef { ObjectRef { name: name(seq), digest: [seq as u8; 32] } }
    /// The record publishing `p`, each of whose outputs is a level-0 file.
    fn record(p: Publication) -> PublishRecord {
        let outputs = p.outputs.iter().map(|output| publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(1), version: None,
            }),
            trie_key: Some(rtdb_format::keys::TrieKey::l0(rtdb_types::BlockIndex(output.name.seq as i64)).unwrap().to_string()),
            ..Default::default()
        }).collect();
        PublishRecord::new(&p, outputs).unwrap()
    }
    fn table() -> TableRef { TableRef::new("public", "docs") }
    fn flush(lo: u64, hi: u64, out: u64) -> Publication {
        Publication { table: table(), base: Pos(hi), inputs: vec![], tail: Some((Pos(lo), Pos(hi))), outputs: vec![object(out)],
            drop_markers_below: None, absorbs_erase: None }
    }
    fn compact(base: u64, inputs: &[u64], out: u64) -> Publication {
        Publication { table: table(), base: Pos(base), inputs: inputs.iter().map(|seq| name(*seq)).collect(), tail: None,
            outputs: vec![object(out)], drop_markers_below: None, absorbs_erase: None }
    }

    #[test]
    fn a_tail_publication_advances_flushed_and_a_replay_is_already_applied() {
        let empty = TableCat::default();
        let flushed = empty.publish(Pos(6), &record(flush(0, 5, 1))).unwrap();
        assert_eq!(flushed.flushed, Pos(5));
        assert_eq!(flushed.l0_count(), 1);
        assert_eq!(flushed.decide(Pos(7), &flush(0, 5, 1)), Decision::AlreadyApplied);
        assert_eq!(flushed.decide(Pos(9), &flush(4, 8, 2)), Decision::TailMismatch);
    }

    #[test]
    fn compaction_retires_its_inputs_and_removed_forgets_only_retired_names() {
        let catalog = TableCat::default().publish(Pos(6), &record(flush(0, 5, 1))).unwrap()
            .publish(Pos(8), &record(flush(5, 7, 2))).unwrap();
        let compacted = catalog.publish(Pos(10), &record(compact(9, &[1, 2], 3))).unwrap();
        assert_eq!(compacted.retiring(), 2);
        assert_eq!(compacted.remove(&[name(3)]), Err(CatalogRefusal(Decision::RemovedLive(name(3)))));
        let removed = compacted.remove(&[name(1), name(2)]).unwrap();
        assert_eq!(removed.retiring(), 0);
        assert_eq!(removed.decide(Pos(11), &compact(9, &[1, 2], 3)), Decision::InputNotLive(name(1)),
            "a re-applied publication whose receipt names are removed refuses without change (CB-2)");
        assert_eq!(removed.decide(Pos(11), &compact(10, &[3], 1)), Decision::Applied,
            "a removed name is forgotten: its freshness rests on the writer's create-only naming (FreshOutputs)");
    }

    #[test]
    fn an_erase_after_the_plan_refuses_unless_witnessed() {
        let mut catalog = TableCat::default().publish(Pos(6), &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Pos(8));
        assert_eq!(catalog.decide(Pos(10), &compact(7, &[1], 2)), Decision::ErasedSincePlan(Pos(8)));
        let witnessed = Publication { absorbs_erase: Some(Pos(8)), ..compact(7, &[1], 2) };
        assert_eq!(catalog.decide(Pos(10), &witnessed), Decision::Applied);
        let early = Publication { absorbs_erase: Some(Pos(9)), ..compact(7, &[1], 2) };
        assert_eq!(catalog.decide(Pos(10), &early), Decision::InvalidErasureWitness(Pos(9)));
    }
}
