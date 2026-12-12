//! Authentication of the catalog bindings used to select a placed read's cut.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use minicbor::{Decoder, Encoder};
use prost::Message as _;
use rtdb_crypto::signed::{Signable, Signed};
use rtdb_history::certificate::{Invalid, Selection};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_typed::read::ReadBinding;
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

/// Opens the signed bindings for the original request.
/// The caller uses the returned selection with the ordinary R79 cut verifier.
pub fn verify(
    cut: &proto::Cut,
    certificate: &proto::CutCertificate,
    queries: &[proto::Query],
    cell: &str,
    pool: &str,
    slot: &PoolSignerSlot,
) -> Result<Selection> {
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
    let mut oids = BTreeMap::new();
    let bindings = queries
        .iter()
        .zip(&bindings.queries)
        .map(|(query, binding)| {
            let query = typed::query(query).map_err(|_| invalid())?.query;
            let expected = query.predicate.selected_tables();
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
                row_cells: Vec::new(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let (tables, windows) = ReadBinding::coverage(&bindings);
    if oids.into_values().collect::<BTreeSet<_>>().len() != tables.len() {
        return Err(invalid());
    }
    Ok(Selection { tables, windows })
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
        assert_eq!(selected.tables, [19]);
        assert_eq!(selected.windows, windows);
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
}
