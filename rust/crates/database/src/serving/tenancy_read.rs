//! One retained family edition under the cut's ordinary certificate.

use std::num::NonZeroUsize;

use rtdb_history::certificate::{self, ClientState, CutEvidence, Invalid, ReadKind, SealedFrame, Selection, Verdict, VerifiedTenancy};
use rtdb_value::{
    cell::KeyHashRange,
    coord::{Cut, Version},
    error::{Anomaly, ForbiddenKind, Kind, Result},
    id::TableRef,
    labels::ReaderScope,
    place::FamilyId,
};

use super::HostedDatabase;

pub struct TenancyRead {
    pub version: Version,
    pub family: FamilyId,
    pub spans: Vec<VerifiedTenancy>,
    pub evidence: CutEvidence,
    pub next: Option<u32>,
}

impl HostedDatabase {
    /// Reads the selected family at a retained cut and authenticates the page including its vacant gaps.
    pub async fn read_tenancy(
        &self, table: &TableRef, family: &[u8], window: KeyHashRange, limit: NonZeroUsize,
        version: Version, scope: &ReaderScope, principal: Option<[u8; 32]>,
    ) -> Result<TenancyRead> {
        self.serve(async {
            let admission = self.handle.admit_replica_read(Some(version.0)).await?;
            let head = admission.mask(&self.linearizable_head().await?);
            let home = head.state();
            let database = self.database_id();
            let at = Cut::new(database, version.0);
            let placement = home.meta.shard_placement().mark_fold_state();
            let placed = placement.placed_from() != 0 && version.0 >= placement.placed_from();
            let missing = || Anomaly::from_code(rtdb_writer::errors::CUT_UNSEALABLE, "The tenancy cut has no verifying certificate")
                .with_context("position", version.0.into());
            home.meta.check_retained_version(version)?;
            head.check_not_undone(version.0)?;
            if !placed && version > head.cut().basis.version() {
                return Err(missing());
            }
            let unknown_table = || Anomaly::from_code(rtdb_typed::errors::UNKNOWN_TABLE, "The tenancy cut requires a declared sliced table");
            let definition = home.meta.definition(table, at).filter(|definition| !definition.dropped).ok_or_else(unknown_table)?;
            if definition.visibility.is_some() && scope != &ReaderScope::Unrestricted {
                return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable).code(),
                    "Reading tenancy on a protected table requires its full read scope"));
            }
            let namespace = home.meta.index().tenancy_namespace(table, at).ok_or_else(unknown_table)?;
            let oid = home.snapshot().table_entry(table).ok_or_else(unknown_table)?.oid;
            let key = home.tenancy_family(table, namespace, family);
            let planned = home.meta.tenancy_at(key, version).into_iter().flat_map(|edition| edition.spans())
                .map(|span| span.range);
            let (page, next, count) = page_window(window, limit, planned);
            let selection = Selection { tables: vec![oid], windows: vec![page.in_place(key.prefix)] };
            let kind = ReadKind::Tenancy { family: key.family };
            let evidence = if placed {
                let certificate = self.adapter_certificate(version.0, &selection, &kind, principal).await?;
                CutEvidence::Certified(Box::new(certificate))
            } else {
                let exact = self.adapter_cut_frame(version.0).await?.ok_or_else(missing)?;
                let frame = SealedFrame {
                    genesis: exact.witness.genesis, seal: exact.witness.seal.ok_or_else(missing)?,
                    opening: exact.frame.opening, path: exact.frame.path,
                };
                let tenancy = rtdb_shard::single_log_tenancy_proof(home, version, &frame, &selection, key.family)?;
                CutEvidence::SingleLog { frame: Box::new(frame), tenancy }
            };
            let mut client = ClientState {
                placed_from: (placement.placed_from() != 0).then(|| placement.placed_from()),
                incarnation_lsn: placement.incarnation().marker_position(),
                ..ClientState::default()
            };
            let Verdict::Certified(verified) = certificate::judge(&evidence, database, version.0, &selection, &kind, &mut client, None)
                .map_err(Invalid::anomaly)? else { return Err(missing()) };
            if verified.tenancy.len() != count {
                return Err(missing());
            }
            self.handle.require_current_family(&crate::read_progress::InflightBasis::of(&head)).await?;
            let current = self.linearizable_head().await?;
            current.state().meta.check_retained_version(version)?;
            current.check_not_undone(version.0)?;
            if current.state().meta.fence_incarnation() != home.meta.fence_incarnation() {
                return Err(missing());
            }
            Ok(TenancyRead { version, family: key.family, spans: verified.tenancy, evidence, next })
        }).await
    }
}

fn page_window(
    window: KeyHashRange, limit: NonZeroUsize, spans: impl Iterator<Item = KeyHashRange>,
) -> (KeyHashRange, Option<u32>, usize) {
    let mut matching = spans.skip_while(|span| span.end() <= u64::from(window.start()))
        .take_while(|span| u64::from(span.start()) < window.end());
    let mut count = 0;
    let mut covered = window.end();
    for span in matching.by_ref().take(limit.get()) {
        covered = span.end();
        count += 1;
    }
    if matching.next().is_some() {
        let next = u32::try_from(covered).expect("A later span starts within the requested coordinate range");
        let page = KeyHashRange::new(window.start(), covered).expect("The last returned span meets the page");
        (page, Some(next), count)
    } else {
        (window, None, count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_tenancy_pages_resume_at_the_last_returned_span_end() {
        let range = |start, end| KeyHashRange::new(start, end).unwrap();
        let limit = NonZeroUsize::new(1).unwrap();
        let spans = [range(1, 4), range(7, 11), range(20, 1 << 32)];
        assert_eq!(page_window(range(2, 25), limit, spans.into_iter()), (range(2, 4), Some(4), 1));
        assert_eq!(page_window(range(4, 25), limit, spans.into_iter()), (range(4, 11), Some(11), 1));
        assert_eq!(page_window(range(11, 25), limit, spans.into_iter()), (range(11, 25), None, 1));
        assert_eq!(page_window(range(4, 7), limit, spans.into_iter()), (range(4, 7), None, 0));
    }
}
