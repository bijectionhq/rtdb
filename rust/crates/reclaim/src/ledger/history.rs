use std::{collections::{BTreeMap, BTreeSet}, ops::RangeInclusive};

use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::kernel::Edge};
use serde::{Deserialize, Serialize};

use {rtdb_budget::kernel::{DatabaseId, Digest, Name, Src}, crate::{EdgeSet, Edges, Position, Scope, SourcePosition, SourceWatermarks}};
use super::image::{Source, WireName};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EdgeRange<C> {
    first: C,
    last: C,
    evidence: Digest,
    rows: BTreeMap<C, Vec<Edge>>,
}

impl<C: Copy + Ord> EdgeRange<C> {
    pub fn checked(first: C, last: C, evidence: Digest, mut rows: BTreeMap<C, Vec<Edge>>) -> Result<Self> {
        if first > last || evidence == [0; 32] || rows.keys().any(|at| !(first..=last).contains(at)) {
            return Err(invalid("The edge range has invalid coordinates or evidence"));
        }
        for edges in rows.values_mut() {
            if edges.iter().any(|edge| matches!(edge.name, Name::Cut(_))) {
                return Err(invalid("A certified edge cannot point to a cut"));
            }
            edges.sort_unstable();
            edges.dedup();
        }
        Ok(Self { first, last, evidence, rows })
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CertifiedHistory {
    catalog: BTreeMap<Position, EdgeRange<Position>>,
    replica: BTreeMap<Position, EdgeRange<Position>>,
    sources: BTreeMap<Src, BTreeMap<SourcePosition, EdgeRange<SourcePosition>>>,
    heads: Option<SourceInventory>,
    intake: BTreeMap<(Position, Src), IntakeWatermark>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceInventory {
    pub through: Position,
    pub evidence: Digest,
    pub heads: BTreeMap<Src, SourcePosition>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IntakeWatermark {
    pub through: Position,
    pub source: Src,
    pub resolved: SourcePosition,
    pub evidence: Digest,
}

pub enum Certification {
    Catalog(EdgeRange<Position>),
    Replica(EdgeRange<Position>),
    Source(Src, EdgeRange<SourcePosition>),
    SourceInventory(SourceInventory),
    Intake(IntakeWatermark),
}

impl CertifiedHistory {
    pub(super) fn record(&mut self, head: Position, evidence: Certification) -> Result<()> {
        match evidence {
            Certification::Catalog(range) if range.last <= head => insert_range(&mut self.catalog, range),
            Certification::Replica(range) if range.first > 0 && range.last <= head => insert_range(&mut self.replica, range),
            Certification::Source(source, range) => insert_range(self.sources.entry(source).or_default(), range),
            Certification::SourceInventory(inventory) if inventory.through <= head && inventory.evidence != [0; 32] => {
                if self.heads.as_ref().is_some_and(|previous| {
                    if previous.through == inventory.through {
                        previous != &inventory
                    } else {
                        previous.through > inventory.through || previous.heads.iter().any(|(source, at)| {
                            inventory.heads.get(source).is_none_or(|next| next < at)
                        })
                    }
                }) {
                    return Err(invalid("A certified source inventory has changed or regressed"));
                }
                self.heads = Some(inventory);
                Ok(())
            }
            Certification::Intake(mark) if mark.through <= head && mark.evidence != [0; 32] => {
                let key = (mark.through, mark.source.clone());
                if self.intake.get(&key).is_some_and(|previous| previous != &mark)
                    || self.intake.values().any(|previous| {
                        previous.source == mark.source
                            && ((previous.through < mark.through && previous.resolved > mark.resolved)
                                || (previous.through > mark.through && previous.resolved < mark.resolved))
                    })
                {
                    return Err(invalid("A certified intake watermark has changed or regressed"));
                }
                self.intake.insert(key, mark);
                Ok(())
            }
            _ => Err(invalid("The certification is outside the applied history")),
        }
    }

    pub(super) fn at(&self, head: Position) -> impl Edges + Sync + '_ {
        AtCut { history: self, head }
    }
}

fn insert_range<C: Copy + Ord>(ranges: &mut BTreeMap<C, EdgeRange<C>>, range: EdgeRange<C>) -> Result<()> {
    if let Some((_, existing)) = ranges.range(..=range.last).next_back()
        && existing.last >= range.first
    {
        return if existing == &range {
            Ok(())
        } else {
            Err(invalid("Certified edge ranges overlap"))
        };
    }
    ranges.insert(range.first, range);
    Ok(())
}

fn covered<C: Copy + Ord>(
    ranges: &BTreeMap<C, EdgeRange<C>>, requested: RangeInclusive<C>, next: impl Fn(C) -> Option<C>,
) -> EdgeSet {
    if requested.is_empty() {
        return EdgeSet::Known(Vec::new());
    }
    let (first, last) = requested.into_inner();
    let start = ranges.range(..=first).next_back().map_or(first, |(&start, _)| start);
    let mut through = first;
    let mut edges = BTreeSet::new();
    for (_, range) in ranges.range(start..=last) {
        if range.last < through {
            continue;
        }
        if range.first > through {
            break;
        }
        edges.extend(range.rows.range(through..=last.min(range.last)).flat_map(|(_, edges)| edges.iter().cloned()));
        if range.last >= last {
            return EdgeSet::Known(edges.into_iter().collect());
        }
        through = next(range.last).expect("a covered range ends before the requested end");
    }
    EdgeSet::Unknown(Scope::Database)
}

struct AtCut<'a> {
    history: &'a CertifiedHistory,
    head: Position,
}

impl SourceWatermarks for AtCut<'_> {
    fn intake_at(&self, source: &Src, through: Position) -> Option<SourcePosition> {
        self.history.intake.get(&(through, source.clone())).map(|mark| mark.resolved)
    }
}

impl Edges for AtCut<'_> {
    fn catalog(&self, cuts: RangeInclusive<Position>) -> EdgeSet {
        covered(&self.history.catalog, cuts, |at| at.checked_add(1))
    }

    fn replica(&self, positions: RangeInclusive<Position>) -> EdgeSet {
        covered(&self.history.replica, positions, |at| at.checked_add(1))
    }

    fn source(&self, source: &Src, positions: RangeInclusive<SourcePosition>) -> EdgeSet {
        if positions.is_empty() {
            return EdgeSet::Known(Vec::new());
        }
        self.history.sources.get(source).map_or(EdgeSet::Unknown(Scope::Database), |ranges| {
            covered(ranges, positions, SourcePosition::next)
        })
    }

    fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
        let inventory = self.history.heads.as_ref()?;
        (inventory.through == self.head).then_some(&inventory.heads)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireHistory {
    database: Digest,
    catalog: Vec<WireRange<Position>>,
    replica: Vec<WireRange<Position>>,
    sources: Vec<(Source, Vec<WireRange<(i64, u64)>>)>,
    source_inventory: Option<WireInventory>,
    intake: Vec<WireWatermark>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireRange<C> {
    first: C,
    last: C,
    evidence: Digest,
    rows: Vec<(C, Vec<(WireName, Digest)>)>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireInventory {
    through: Position,
    evidence: Digest,
    heads: Vec<(Source, (i64, u64))>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireWatermark {
    through: Position,
    source: Source,
    resolved: (i64, u64),
    evidence: Digest,
}

impl<C> WireRange<C> {
    fn encode<D: Copy + Ord>(range: &EdgeRange<D>, coord: impl Fn(D) -> C) -> Self {
        Self {
            first: coord(range.first), last: coord(range.last), evidence: range.evidence,
            rows: range.rows.iter().map(|(&at, edges)| {
                (coord(at), edges.iter().map(|edge| (edge.name.clone().into(), edge.digest)).collect())
            }).collect(),
        }
    }

    fn decode<D: Copy + Ord>(self, coord: impl Fn(C) -> D) -> Result<EdgeRange<D>> {
        let mut rows = BTreeMap::new();
        for (at, edges) in self.rows {
            let edges = edges.into_iter().map(|(name, digest)| Edge { name: name.into(), digest }).collect();
            if rows.insert(coord(at), edges).is_some() {
                return Err(invalid("A certified range repeats a coordinate"));
            }
        }
        EdgeRange::checked(coord(self.first), coord(self.last), self.evidence, rows)
    }
}

pub(super) fn encode(database: DatabaseId, history: &CertifiedHistory) -> Result<Vec<u8>> {
    let wire = WireHistory {
        database: database.0,
        catalog: history.catalog.values().map(|range| WireRange::encode(range, |at| at)).collect(),
        replica: history.replica.values().map(|range| WireRange::encode(range, |at| at)).collect(),
        sources: history.sources.iter().map(|(source, ranges)| {
            (source.clone().into(), ranges.values().map(|range| WireRange::encode(range, SourcePosition::parts)).collect())
        }).collect(),
        source_inventory: history.heads.as_ref().map(|inventory| WireInventory {
            through: inventory.through, evidence: inventory.evidence,
            heads: inventory.heads.iter().map(|(source, at)| (source.clone().into(), at.parts())).collect(),
        }),
        intake: history.intake.values().map(|mark| WireWatermark {
            through: mark.through, source: mark.source.clone().into(), resolved: mark.resolved.parts(), evidence: mark.evidence,
        }).collect(),
    };
    serde_json::to_vec(&wire).map_err(invalid)
}

pub(super) fn decode(database: DatabaseId, head: Position, bytes: &[u8]) -> Result<CertifiedHistory> {
    let wire: WireHistory = serde_json::from_slice(bytes).map_err(invalid)?;
    if wire.database != database.0 {
        return Err(invalid("The history certification names a different database"));
    }
    let coord = |(time, ordinal)| SourcePosition::from_parts(time, ordinal);
    let mut history = CertifiedHistory::default();
    for range in wire.catalog {
        history.record(head, Certification::Catalog(range.decode(|at| at)?))?;
    }
    for range in wire.replica {
        history.record(head, Certification::Replica(range.decode(|at| at)?))?;
    }
    for (source, ranges) in wire.sources {
        let source = Src::from(source);
        for range in ranges {
            history.record(head, Certification::Source(source.clone(), range.decode(coord)?))?;
        }
    }
    if let Some(WireInventory { through, evidence, heads }) = wire.source_inventory {
        let count = heads.len();
        let heads: BTreeMap<_, _> = heads.into_iter().map(|(source, at)| (source.into(), coord(at))).collect();
        if heads.len() != count {
            return Err(invalid("A certified inventory repeats a source identity"));
        }
        history.record(head, Certification::SourceInventory(SourceInventory { through, evidence, heads }))?;
    }
    for mark in wire.intake {
        history.record(head, Certification::Intake(IntakeWatermark {
            through: mark.through, source: mark.source.into(), resolved: coord(mark.resolved), evidence: mark.evidence,
        }))?;
    }
    Ok(history)
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.storage/reclaim-history", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use {rtdb_budget::kernel::KeyName, rtdb_value::coord::Version};

    #[test]
    fn certified_ranges_join_adjacent_coverage_without_inventing_edges_at_gaps() {
        let database = DatabaseId([6; 32]);
        let frame_key = Edge { name: Name::Key(KeyName { domain: database, generation: 1 }), digest: [3; 32] };
        let record = Edge { name: Name::Version(Version(11)), digest: [4; 32] };
        let mut history = CertifiedHistory::default();
        let range = |first, last, at, edge| EdgeRange::checked(first, last, [8; 32], [(at, vec![edge])].into()).unwrap();
        history.record(12, Certification::Replica(range(7, 9, 8, frame_key.clone()))).unwrap();
        history.record(12, Certification::Replica(range(11, 12, 12, record.clone()))).unwrap();
        assert_eq!(history.at(12).replica(9..=11), EdgeSet::Unknown(Scope::Database));
        assert_eq!(history.at(12).replica(9..=9), EdgeSet::Known(Vec::new()));
        assert!(history.record(12, Certification::Replica(range(9, 10, 10, record.clone()))).is_err());
        history.record(12, Certification::Replica(EdgeRange::checked(10, 10, [9; 32], BTreeMap::new()).unwrap())).unwrap();
        assert_eq!(history.at(12).replica(8..=12), EdgeSet::Known(vec![record, frame_key]));
        assert_eq!(history.at(12).replica(6..=12), EdgeSet::Unknown(Scope::Database));
        assert_eq!(history.at(12).replica(11..=13), EdgeSet::Unknown(Scope::Database));
        assert_eq!(history.at(12).catalog(12..=12), EdgeSet::Unknown(Scope::Database));

        let encoded = encode(database, &history).unwrap();
        assert_eq!(decode(database, 12, &encoded).unwrap(), history);
        assert!(decode(DatabaseId([7; 32]), 12, &encoded).is_err());
        assert!(decode(database, 11, &encoded).is_err());
    }
}
