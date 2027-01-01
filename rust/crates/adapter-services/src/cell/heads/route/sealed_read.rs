//! Typed snapshot reads of a terminally sealed database (`rtdb.v1.Rtdb/Query` at an exact cut): a range split's sealed parent
//! answers the typed queries a live database answers, at an exact cut from its pinned floor through its terminal cut,
//! for the length of its terminal retention hold (round-30 J8b). A Capture snapshot epoch taken before a split
//! finishes here; new epochs open on the children.

use rtdb_cell::head_access::SealedDatabase;
use rtdb_value::error::public;
use rtdb_adapter_feeds::feeds::AdapterRows;
use rtdb_domain::scope::ScopeFilter;
use rtdb_storage_encoding::coord::Version;

use crate::protocol::pages::{birth_cut_evidence, frame_cut_evidence, genesis_cut_evidence, requires_certificate, seal_unavailable, typed_read_page};
use crate::protocol::seal_evidence::frame_of_version;

use super::{page_step::{SealedCut, sealed_cut}, sealed_changes::{cut_refusal, sealed_error}};
use super::*;

impl BoundHeads {
    pub(super) async fn sealed_snapshot_read(&self, request: DecodedSealedRead) -> Reply<Cleared<proto::ReadPage>> {
        let id = uuid::Uuid::from_bytes(request.database.0);
        let queries = request.queries;
        let (admitted, pool, scope) = self.sealed_read_scope(id).await?;
        // The page shows the seal evidence of its whole cut, so its reader sees every row of the database that `id` opens.
        if scope != ScopeFilter::Database { return Err(Reason::Unauthorized(Default::default())); }
        let reader = self.heads.sealed_changes_reader.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let sealed = self.heads.access.open_sealed_changes(reader, &pool, admitted).await.map_err(sealed_error())?;
        let tokens = sealed.read_tokens();
        let queries = crate::protocol::read_cursors::open_section_cursors(queries, &tokens).await?;
        let at = request.at;
        let named = proto::Cut { database_id: Bytes::copy_from_slice(&request.database.0), position: Some(at), time_micros: None };
        check_snapshot_cut(&sealed, at, &named)?;
        let page = async {
            let read = AdapterRows::read_typed_columnar_bounded(
                sealed.head(), &sealed.files(), &queries, Some(at), &scope, false, request.max_page_bytes, request.work.clone(),
            ).await.map_err(|error| snapshot_failure(&error, &named))?;
            let cut = crate::protocol::pages::read_cut(request.database, &read)?;
            let evidence = snapshot_evidence(&sealed, &cut).await?;
            let page = typed_read_page(cut, &read, Some(evidence), Some(&[]), &tokens).await?;
            crate::protocol::pages::bounded_read_page(page, crate::protocol::change_feed::MAX_GRPC_MESSAGE_BYTES as u64)
        }.await;
        // The hold and the authority are confirmed again after the read, so a page never outlives either; the page is
        // released by the authority confirmed then.
        let page = async {
            self.heads.access.confirm_sealed_hold(reader, &pool, admitted).await.map_err(sealed_error())?;
            self.confirm_reader(id, admitted, &pool, &scope).await?;
            self.sealed_read_release(id).await?;
            sealed.clear_family(page).await.map_err(|error| refusal(&error))
        }.await.inspect_err(|_| request.work.discard())?;
        page.transpose()
    }
}

fn snapshot_failure(error: &Anomaly, named: &proto::Cut) -> Reason {
    match page_step::retired_snapshot(error.has_detail(public::CUT_RETIRED), named) {
        Some(cut) => Reason::CutRetired(proto::CutRetired { cut: Some(cut.clone()) }),
        None => refusal(error),
    }
}

fn check_snapshot_cut(sealed: &SealedDatabase, at: u64, named: &proto::Cut) -> Reply<()> {
    match sealed_cut(at, sealed.pinned_floor().position, sealed.terminal()) {
        SealedCut::Answers => {}
        SealedCut::Unsealable => {
            return Err(Reason::CutUnsealable(proto::CutUnsealable { cut: Some(named.clone()), inherited_through: None }));
        }
        SealedCut::Retired => return Err(Reason::CutRetired(proto::CutRetired { cut: Some(named.clone()) })),
    }
    sealed.head().check_not_undone(at).map_err(|error| refusal(&error))
}

async fn snapshot_evidence(sealed: &SealedDatabase, cut: &proto::Cut) -> Reply<proto::ReadCutEvidence> {
    let answered = cut.told().map_err(|_| Reason::Internal(Empty {}))?.position;
    if answered == 0 { return Ok(genesis_cut_evidence()); }
    let opening = sealed.cut_opening(answered).await.map_err(|error| cut_refusal(&error, cut))?;
    snapshot_opening(opening, answered, cut)
}

fn snapshot_opening(
    opening: Option<rtdb_database::serving::CutOpening>, answered: u64, cut: &proto::Cut,
) -> Reply<proto::ReadCutEvidence> {
    use rtdb_database::serving::CutOpening;
    match opening {
        // The birth record opens the cut its database was born at. It signs no earlier one.
        Some(CutOpening::Birth(birth)) => birth_cut_evidence(&birth).map_err(|error| refusal(&error)),
        Some(CutOpening::Inherited { through, .. }) => Err(Reason::CutUnsealable(proto::CutUnsealable {
            cut: Some(cut.clone()), inherited_through: Some(through.0),
        })),
        Some(CutOpening::Frame(packet)) => snapshot_packet(&packet, answered, cut),
        None => Err(seal_unavailable(cut)),
    }
}

fn snapshot_packet(packet: &rtdb_log::CommittedPacket, answered: u64, cut: &proto::Cut) -> Reply<proto::ReadCutEvidence> {
    if requires_certificate(packet, cut)? {
        return Err(Reason::CertificateRequired(proto::CertificateRequired { cut: Some(cut.clone()) }));
    }
    let opened = frame_of_version(packet, Version(answered)).map(|at| frame_cut_evidence(packet, at));
    page_step::snapshot_frame(opened).ok_or_else(|| seal_unavailable(cut))
}
