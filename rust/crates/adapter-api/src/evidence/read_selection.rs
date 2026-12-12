//! Authentication of the catalog bindings used to select a placed read's cut.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use minicbor::{Decoder, Encoder};
use prost::Message as _;
use rtdb_crypto::signed::{Signable, Signed};
use rtdb_history::certificate::{Invalid, Selection, Verified};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_typed::read::{ReadBinding, RowCell, point_keys};
use rtdb_value::{cell::CellRange, error::Result};
use sha2::{Digest as _, Sha256};

use crate::{data::v1 as proto, typed};

struct ReadSelectionSeal {
    activation: u64,
    cell: String,
    pool: String,
    digest: [u8; 32],
}

impl Signable for ReadSelectionSeal {
    const DOMAIN: &'static str = "rtdb.data.v1/read-selection/v1";
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut buffer = Encoder::new(Vec::new());
        buffer
            .array(4)
            .and_then(|b| {
                b.u64(self.activation)?
                    .str(&self.cell)?
                    .str(&self.pool)?
                    .bytes(&self.digest)
            })
            .expect("Vec write");
        buffer.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(4) {
            return None;
        }
        let activation = decoder.u64().ok()?;
        let cell = decoder.str().ok()?.to_owned();
        let pool = decoder.str().ok()?.to_owned();
        let digest = decoder.bytes().ok()?.try_into().ok()?;
        (decoder.position() == bytes.len()).then_some(Self {
            activation,
            cell,
            pool,
            digest,
        })
    }
}

/// Commits to the original queries before cursor opening or other lowering.
pub fn query_digest(queries: &[proto::Query]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.data.v1/read-queries/v1\0");
    for query in queries {
        digest.update(query.encode_length_delimited_to_vec());
    }
    digest.finalize().into()
}

fn digest(
    cut: &proto::Cut,
    certificate: &proto::CutCertificate,
    queries: [u8; 32],
) -> Result<[u8; 32]> {
    if certificate.version != cut.position || cut.database_id.len() != 16 {
        return Err(Invalid::Malformed.anomaly());
    }
    let mut certificate = certificate.clone();
    certificate
        .read_selection
        .as_mut()
        .ok_or_else(|| Invalid::Malformed.anomaly())?
        .seal = Bytes::new();
    let mut digest = Sha256::new();
    digest.update(queries);
    digest.update(cut.encode_length_delimited_to_vec());
    digest.update(certificate.encode_length_delimited_to_vec());
    Ok(digest.finalize().into())
}

pub fn seal(
    cut: &proto::Cut,
    certificate: &mut proto::CutCertificate,
    queries: [u8; 32],
    bindings: &[ReadBinding],
    cell: &str,
    pool: &str,
    signer: &PoolSigner,
) -> Result<()> {
    use proto::read_selection_bindings::{QueryBinding, RowCell, TableBinding};

    if bindings.is_empty() || certificate.read_selection.is_some() {
        return Err(Invalid::Malformed.anomaly());
    }
    let bindings = bindings
        .iter()
        .map(|binding| QueryBinding {
            tables: binding
                .tables
                .iter()
                .map(|(table, &oid)| TableBinding {
                    table: Some(typed::table_to_wire(table)),
                    oid,
                })
                .collect(),
            row_cells: binding.row_cells.iter().map(|row| RowCell {
                place: Bytes::copy_from_slice(&row.place),
                id: Bytes::copy_from_slice(&row.id),
                cell: row.cell,
            }).collect(),
            windows: binding
                .windows
                .iter()
                .map(|range| proto::CellWindow {
                    start: range.start,
                    end: range.end,
                })
                .collect(),
        })
        .collect();
    certificate.read_selection = Some(proto::ReadSelectionBindings {
        queries: bindings,
        seal: Bytes::new(),
    });
    let statement = ReadSelectionSeal {
        activation: signer.version(),
        cell: cell.to_owned(),
        pool: pool.to_owned(),
        digest: digest(cut, certificate, queries)?,
    };
    certificate
        .read_selection
        .as_mut()
        .expect("installed bindings")
        .seal = Bytes::from(Signed::sign(&statement, signer)?.into_bytes());
    Ok(())
}

/// Selection opened from the pool seal, tied to the exact cut and certificate it signed.
pub struct BoundSelection {
    selection: Selection,
    row_cells: Vec<Vec<RowCell>>,
    cut: proto::Cut,
    certificate_digest: [u8; 32],
}

impl BoundSelection {
    pub fn selection(&self) -> &Selection { &self.selection }

    pub fn row_cells(&self) -> &[Vec<RowCell>] { &self.row_cells }

    pub fn cell_bound(&self) -> bool {
        !self.row_cells.is_empty() && self.row_cells.iter().all(|rows| !rows.is_empty())
    }

    pub(super) fn opens(&self, cut: &proto::Cut, wire: &proto::CutCertificate) -> bool {
        &self.cut == cut && self.certificate_digest == super::certificate::page_digest(wire)
    }

    /// Requires every image key to belong to the owner of the fired index at the same cut.
    pub fn require_fired_owner(&self, verified: &Verified, owner: u32) -> Result<()> {
        if !self.cell_bound() || verified.database.as_slice() != self.cut.database_id.as_ref()
            || verified.version != self.cut.position
            || self.row_cells.iter().flatten().any(|row| !verified.owner_windows.iter().any(|leaf| {
                leaf.shard == owner && leaf.start <= row.cell && u128::from(row.cell) < leaf.end_wide()
            }))
        {
            return Err(Invalid::Owners.anomaly());
        }
        Ok(())
    }
}

/// Opens the signed bindings for the original request.
/// The caller uses the returned selection with the ordinary R79 cut verifier.
pub fn verify(
    cut: &proto::Cut,
    certificate: &proto::CutCertificate,
    queries: &[proto::Query],
    cell: &str,
    pool: &str,
    slot: &PoolSignerSlot,
) -> Result<BoundSelection> {
    let invalid = || Invalid::Malformed.anomaly();
    let bindings = certificate.read_selection.as_ref().ok_or_else(invalid)?;
    if queries.is_empty() || queries.len() != bindings.queries.len() {
        return Err(invalid());
    }
    let statement = Signed::<ReadSelectionSeal>::from_bytes(&bindings.seal)?.verify(slot.key())?;
    if statement.activation != slot.version()
        || statement.cell != cell
        || statement.pool != pool
        || statement.digest != digest(cut, certificate, query_digest(queries))?
    {
        return Err(invalid());
    }
    let mut placed = BTreeSet::new();
    if let Some(proto::cut_certificate::Opening::CriticalPlaced(opening)) = &certificate.opening
        && let Some(tables) = &opening.tables
    {
        for class in super::certificate::decode_table_classes(tables)? {
            // The R79 verifier checks this positive table opening against the authenticated trail.
            if matches!(class.run.as_slice(), [leaf] if leaf.oid == class.oid) {
                placed.insert(class.oid);
            }
        }
    }
    let mut oids = BTreeMap::new();
    let bindings = queries
        .iter()
        .zip(&bindings.queries)
        .map(|(query, binding)| {
            let query = typed::query(query).map_err(|_| invalid())?.query;
            let expected: BTreeSet<_> = query.predicates().flat_map(|predicate| predicate.selected_tables()).collect();
            let tables = binding
                .tables
                .iter()
                .map(|entry| {
                    let table = typed::table(entry.table.as_ref()).map_err(|_| invalid())?;
                    if entry.oid == 0
                        || oids
                            .insert(entry.oid, table.clone())
                            .is_some_and(|prior| prior != table)
                    {
                        return Err(invalid());
                    }
                    Ok((table, entry.oid))
                })
                .collect::<Result<Vec<_>>>()?;
            let windows = binding
                .windows
                .iter()
                .map(|range| CellRange::new(range.start, range.end))
                .collect::<Result<Vec<_>>>()?;
            if !tables.iter().map(|(name, _)| name).eq(expected.iter())
                || !windows.windows(2).all(|pair| {
                    pair[0] < pair[1] && pair[0].end_wide() <= u128::from(pair[1].start)
                })
            {
                return Err(invalid());
            }
            let expected_keys = point_keys(&query, tables.iter().any(|(name, oid)| {
                *name == query.predicate.table && placed.contains(oid)
            }));
            let row_cells: Vec<_> = binding.row_cells.iter().map(|row| RowCell {
                place: row.place.to_vec(), id: row.id.to_vec(), cell: row.cell,
            }).collect();
            if let Some(keys) = expected_keys {
                if !row_cells.iter().map(|row| (&row.place, &row.id)).eq(keys.iter().map(|(place, id)| (place, id)))
                    || windows != RowCell::windows(&row_cells)
                {
                    return Err(invalid());
                }
            } else if !row_cells.is_empty() {
                return Err(invalid());
            }
            match &query.shape {
                rtdb_typed::query::Shape::StrictScan { cells, .. }
                    if queries.len() == 1 && certificate.scan_window.is_some() && windows == [*cells] => {}
                rtdb_typed::query::Shape::StrictScan { .. } => return Err(Invalid::ScanWindow.anomaly()),
                _ if certificate.scan_window.is_some() => return Err(Invalid::ScanWindow.anomaly()),
                _ => {}
            }
            Ok(ReadBinding {
                tables: tables.into_iter().collect(),
                windows,
                row_cells,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let (tables, windows) = ReadBinding::coverage(&bindings);
    if oids.into_values().collect::<BTreeSet<_>>().len() != tables.len() {
        return Err(invalid());
    }
    Ok(BoundSelection {
        selection: Selection { tables, windows },
        row_cells: bindings.into_iter().map(|binding| binding.row_cells).collect(),
        cut: cut.clone(),
        certificate_digest: super::certificate::page_digest(certificate),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::model::TableName;

    #[test]
    fn seal_binds_original_queries_catalog_windows_and_cut() {
        let table = TableName::new("app", "rows").unwrap();
        let query = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(typed::table_to_wire(&table)),
                places: vec![Bytes::from_static(b"tenant-a")],
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
            ..Default::default()
        };
        let request = [query];
        let cut = proto::Cut {
            database_id: Bytes::from_static(&[5; 16]),
            position: 7,
            time_micros: Some(42),
        };
        let mut certificate = proto::CutCertificate {
            version: 7,
            ..Default::default()
        };
        let windows = vec![CellRange::new(1, Some(2)).unwrap()];
        let bindings = [ReadBinding {
            tables: BTreeMap::from([(table, 19)]),
            windows: windows.clone(),
            row_cells: Vec::new(),
        }];
        let signer = PoolSigner::new(1, &[7; 32]);
        seal(
            &cut,
            &mut certificate,
            query_digest(&request),
            &bindings,
            "cell",
            "pool",
            &signer,
        )
        .unwrap();
        let slot = signer.slot();
        let verify = |cut: &proto::Cut, certificate: &proto::CutCertificate, request: &[proto::Query]| {
            super::verify(cut, certificate, request, "cell", "pool", &slot)
        };
        let selected = verify(&cut, &certificate, &request).unwrap();
        assert_eq!(selected.selection().tables, [19]);
        assert_eq!(selected.selection().windows, windows);
        assert!(
            verify(
                &proto::Cut {
                    time_micros: Some(43),
                    ..cut.clone()
                },
                &certificate,
                &request
            )
            .is_err()
        );
        let mut altered = request.clone();
        altered[0].predicate.as_mut().unwrap().places[0] = Bytes::from_static(b"tenant-b");
        assert!(verify(&cut, &certificate, &altered).is_err());
        certificate.read_selection.as_mut().unwrap().queries[0].tables[0].oid = 20;
        assert!(verify(&cut, &certificate, &request).is_err());
    }

    #[test]
    fn exact_point_footprint_refuses_a_signed_missing_key_or_different_cell_window() {
        use rtdb_typed::{filter::{Column, Compare, Filter, Predicate, ValidSelect},
            model::Value, query::{Projection, Query, Shape}};

        let table = TableName::new("app", "rows").unwrap();
        let query = Query {
            predicate: Predicate {
                table: table.clone(), places: [b"tenant-a".to_vec()].into(),
                families: BTreeSet::new(), valid: ValidSelect::All,
                filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(b"target".to_vec()) }),
            },
            shape: Shape::Rows { project: Projection::All, order: vec![], limit: 1, after: None },
            staged: Default::default(), section_after: None,
        };
        let request = [typed::query_to_wire(&query, None).unwrap()];
        let cut = proto::Cut { database_id: Bytes::from_static(&[5; 16]), position: 7, time_micros: Some(42) };
        let signer = PoolSigner::new(1, &[7; 32]);
        let binding = ReadBinding {
            tables: BTreeMap::from([(table, 19)]),
            windows: vec![CellRange::new(1, Some(2)).unwrap()],
            row_cells: vec![RowCell { place: b"tenant-a".to_vec(), id: b"target".to_vec(), cell: 1 }],
        };
        let opening = |binding: &ReadBinding| {
            let mut proof = proto::CutCertificate {
                version: 7,
                opening: Some(proto::cut_certificate::Opening::CriticalPlaced(proto::PlacedCutCertificate {
                    tables: Some(proto::TableProof {
                        classes: vec![proto::table_proof::Class { oid: 19, run: Some(proto::RangeProof {
                            leaves: vec![Bytes::copy_from_slice(&19u32.to_be_bytes())], ..Default::default()
                        }) }],
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            };
            seal(&cut, &mut proof, query_digest(&request), std::slice::from_ref(binding), "cell", "pool", &signer).unwrap();
            verify(&cut, &proof, &request, "cell", "pool", &signer.slot())
        };
        assert!(opening(&binding).unwrap().cell_bound());
        assert!(opening(&ReadBinding { row_cells: vec![], ..binding.clone() }).is_err());
        assert!(opening(&ReadBinding { windows: vec![CellRange::ALL], ..binding }).is_err());
    }

}
