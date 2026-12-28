//! Authentication of the catalog bindings used to select a placed read's cut.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection_step;

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_crypto::cbor::Reader;
use prost::Message as _;
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_frame_evidence::certificate::{Invalid, Selection};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_typed_model::read::{ReadBinding, RowCell};
use rtdb_value::error::Result;
use rtdb_domain::cell::CellRange;
use sha2::{Digest as _, Sha256};

use super::{pool_step, seal_step};
use crate::{v1::tables as proto, typed};

struct ReadSelectionSeal {
    activation: u64,
    cell: String,
    pool: String,
    digest: [u8; 32],
}

impl Signable for ReadSelectionSeal {
    const DOMAIN: SigningDomain = SigningDomain::ReadSelection;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        super::cbor(|b| b.array(seal_step::seal_items()).u64(self.activation).str(&self.cell).str(&self.pool).bytes(&self.digest))
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if !seal_step::is_seal(decoder.array()?) {
            return None;
        }
        let activation = decoder.u64()?;
        let cell = decoder.str()?.to_owned();
        let pool = decoder.str()?.to_owned();
        let digest = decoder.bytes()?.try_into().ok()?;
        seal_step::finish_seal(decoder.finished(), Self {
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
    if !pool_step::selection_cut(cut.database_id.len(), cut.position, certificate.version) {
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

    if !pool_step::can_seal(bindings.len(), certificate.read_selection.is_some()) {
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
                    start: Some(range.start),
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
    let selection = certificate.read_selection.as_mut().ok_or_else(|| Invalid::Malformed.anomaly())?;
    selection.seal = Bytes::from(Signed::sign(&statement, signer)?.into_bytes());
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

    pub(super) fn opens(&self, cut: &proto::Cut, wire: &proto::CutCertificate) -> bool {
        let proto::Cut { database_id: held, position: at, time_micros: time } = &self.cut;
        let proto::Cut { database_id, position, time_micros } = cut;
        selection_step::same_cut((held, *at, *time), (database_id, *position, *time_micros))
            && selection_step::attests(self.certificate_digest, super::certificate::page_digest(wire))
    }

}

fn open_binding(
    query: &proto::Query,
    binding: &proto::read_selection_bindings::QueryBinding,
    oids: &mut BTreeMap<u32, rtdb_typed_model::model::TableName>,
    scan_window: bool,
    query_count: usize,
) -> Result<ReadBinding> {
    let invalid = || Invalid::Malformed.anomaly();
    let query = typed::query(query).map_err(|_| invalid())?.query;
    let expected: BTreeSet<_> = query.predicates().flat_map(|predicate| predicate.selected_tables()).collect();
    let tables = binding
        .tables
        .iter()
        .map(|entry| {
            let table = typed::table(entry.table.as_ref()).map_err(|_| invalid())?;
            let prior = oids.insert(entry.oid, table.clone()).map(|prior| prior == table);
            if !selection_step::oid_stands(entry.oid, prior) {
                return Err(invalid());
            }
            Ok((table, entry.oid))
        })
        .collect::<Result<Vec<_>>>()?;
    let windows = binding
        .windows
        .iter()
        .map(|range| CellRange::new(range.start.ok_or_else(invalid)?, range.end))
        .collect::<Result<Vec<_>>>()?;
    let exact = match &query.shape {
        rtdb_typed_model::query::Shape::StrictScan { cells, .. } => Some(selection_step::sole_window(&windows) == Some(cells)),
        _ => None,
    };
    selection_step::admit_binding(
        tables.iter().map(|(name, _)| name).eq(expected.iter()),
        windows.is_sorted_by(|before, after| {
            pool_step::ordered_windows(before < after, before.end_wide(), after.start)
        }),
        binding.row_cells.len(),
        exact, scan_window, query_count,
    ).map_err(|fault| match fault {
        selection_step::BindingFault::Malformed => invalid(),
        selection_step::BindingFault::ScanWindow => Invalid::ScanWindow.anomaly(),
    })?;
    Ok(ReadBinding {
        tables: tables.into_iter().collect(),
        windows,
        row_cells: Vec::new(),
    })
}

/// Opens the signed bindings for the original request.
/// The caller uses the returned selection with the ordinary R79 cut verifier. A critical placed opening's table classes are
/// read only through the installed cut `verifier`, and refused typed without one.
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
    if !pool_step::bound_queries(queries.len(), bindings.queries.len()) {
        return Err(invalid());
    }
    let statement = Signed::<ReadSelectionSeal>::from_bytes(&bindings.seal)?.verify(slot.key())?;
    if !pool_step::in_scope(statement.cell == cell, statement.pool == pool, statement.activation, slot.version())
        || !selection_step::attests(statement.digest, digest(cut, certificate, query_digest(queries))?)
    {
        return Err(invalid());
    }
    let mut oids = BTreeMap::new();
    let bindings = queries
        .iter()
        .zip(&bindings.queries)
        .map(|(query, binding)| open_binding(query, binding, &mut oids, certificate.scan_window.is_some(), queries.len()))
        .collect::<Result<Vec<_>>>()?;
    let (tables, windows) = ReadBinding::coverage(&bindings);
    if !selection_step::one_oid_each(oids.into_values().collect::<BTreeSet<_>>().len(), tables.len()) {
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
    use rtdb_typed_model::model::TableName;

    #[test]
    fn a_reopened_selection_preserves_a_zero_cut_and_every_digest_byte() {
        let held: selection_step::Cut<'_> = (&[7; 16], Some(0), Some(0));
        assert!(selection_step::same_cut(held, held));
        assert!(!selection_step::same_cut(held, (held.0, None, held.2)));
        assert!(!selection_step::same_cut(held, (held.0, held.1, None)));
        let mut database = [7; 16];
        database[15] = 8;
        assert!(!selection_step::same_cut(held, (&database, held.1, held.2)));
        let mut digest = [0; 32];
        digest[31] = 1;
        assert!(!selection_step::attests([0; 32], digest));
    }

    #[test]
    fn a_selection_seal_has_four_fields_and_no_suffix() {
        let seal = ReadSelectionSeal { activation: 7, cell: "c".into(), pool: "p".into(), digest: [3; 32] };
        let mut bytes = seal.encode_cbor();
        let opened = ReadSelectionSeal::decode_cbor(&bytes).unwrap();
        assert_eq!((opened.activation, opened.cell, opened.pool, opened.digest), (7, seal.cell, seal.pool, [3; 32]));
        bytes.push(0);
        assert!(ReadSelectionSeal::decode_cbor(&bytes).is_none());
        let _ = bytes.pop();
        bytes[0] = 0x85;
        assert!(ReadSelectionSeal::decode_cbor(&bytes).is_none());
    }

    #[test]
    fn seal_binds_original_queries_catalog_windows_and_cut() {
        let table = TableName::new("app", "rows").unwrap();
        let query = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(typed::table_to_wire(&table)),
                partition_in: vec![Bytes::from_static(b"tenant-a")],
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
            ..Default::default()
        };
        let request = [query];
        let cut = proto::Cut {
            database_id: Bytes::from_static(&[5; 16]),
            position: Some(7),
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
        assert!(selected.opens(&cut, &certificate));
        for other in [
            proto::Cut { database_id: Bytes::from_static(&[6; 16]), ..cut.clone() },
            proto::Cut { position: None, ..cut.clone() },
            proto::Cut { position: Some(8), ..cut.clone() },
            proto::Cut { time_micros: None, ..cut.clone() },
            proto::Cut { time_micros: Some(0), ..cut.clone() },
        ] {
            assert!(!selected.opens(&other, &certificate));
        }
        for (first, second, valid) in [(19, 19, true), (0, 0, false), (19, 20, false)] {
            let mut candidate = proto::CutCertificate { version: 7, ..Default::default() };
            let repeated = [request[0].clone(), request[0].clone()];
            let pair = [first, second].map(|oid| ReadBinding {
                tables: BTreeMap::from([(TableName::new("app", "rows").unwrap(), oid)]),
                windows: windows.clone(),
                row_cells: Vec::new(),
            });
            seal(&cut, &mut candidate, query_digest(&repeated), &pair, "cell", "pool", &signer).unwrap();
            assert_eq!(verify(&cut, &candidate, &repeated).is_ok(), valid);
        }
        assert!(super::verify(&cut, &certificate, &request, "cell", "other", &slot).is_err());
        assert!(verify(&cut, &certificate, &[]).is_err());
        assert!(seal(&cut, &mut certificate, query_digest(&request), &bindings, "cell", "pool", &signer).is_err());
        assert!(verify(&cut, &certificate, &request).is_ok());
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
        altered[0].predicate.as_mut().unwrap().partition_in[0] = Bytes::from_static(b"tenant-b");
        assert!(verify(&cut, &certificate, &altered).is_err());
        certificate.read_selection.as_mut().unwrap().queries[0].tables[0].oid = 20;
        assert!(!selected.opens(&cut, &certificate));
        assert!(verify(&cut, &certificate, &request).is_err());
    }

    #[test]
    fn malformed_bindings_precede_scan_mismatch_and_a_scan_takes_one_window() {
        use selection_step::{BindingFault, admit_binding, sole_window};
        for (tables, ordered, rows) in [(false, true, 0), (true, false, 0), (true, true, 1)] {
            assert_eq!(admit_binding(tables, ordered, rows, Some(false), true, 2), Err(BindingFault::Malformed));
        }
        let wanted = CellRange::new(1, Some(2)).unwrap();
        let other = CellRange::new(2, None).unwrap();
        for windows in [vec![], vec![other], vec![wanted, other]] {
            let exact = sole_window(&windows) == Some(&wanted);
            assert_eq!(admit_binding(true, true, 0, Some(exact), true, 1), Err(BindingFault::ScanWindow));
        }
        let exact = sole_window(&[wanted]) == Some(&wanted);
        assert_eq!(admit_binding(true, true, 0, Some(exact), true, 1), Ok(()));
    }

    #[test]
    fn scan_evidence_requires_the_sole_query_and_its_exact_window() {
        assert!(pool_step::scan_window(None, false, 2));
        assert!(!pool_step::scan_window(None, true, 1));
        assert!(pool_step::scan_window(Some(true), true, 1));
        assert!(!pool_step::scan_window(Some(true), false, 1));
        assert!(!pool_step::scan_window(Some(false), true, 1));
        assert!(!pool_step::scan_window(Some(true), true, 2));
        assert!(pool_step::ordered_windows(true, 5, 5));
        assert!(!pool_step::ordered_windows(true, 5, 4));
        assert!(!pool_step::ordered_windows(true, 1u128 << 64, u64::MAX));
    }

}
