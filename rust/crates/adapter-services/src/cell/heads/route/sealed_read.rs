//! Typed snapshot reads of a terminally sealed database (`rtdb.v1.Rtdb/Query` at an exact cut): a range split's sealed parent
//! answers the typed queries a live database answers, at an exact cut from its pinned floor through its terminal cut,
//! for the length of its terminal retention hold (round-30 J8b). A Capture snapshot epoch taken before a split
//! finishes here; new epochs open on the children.

use rtdb_cell::head_access::SealedDatabase;
use rtdb_value::error::public;
use rtdb_adapter_feeds::feeds::AdapterRows;
use rtdb_domain::scope::ScopeFilter;

use crate::protocol::pages::{birth_cut_evidence, cut_evidence, frame_sealed_exactly, typed_read_page};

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
            ).await.map_err(|error| {
                if error.has_detail(public::CUT_RETIRED) {
                    Reason::CutRetired(proto::CutRetired { cut: Some(named.clone()) })
                } else {
                    refusal(&error)
                }
            })?;
            let cut = crate::protocol::pages::read_cut(request.database, &read)?;
            let evidence = snapshot_evidence(&sealed, &cut).await?;
            if !sealed.fleet_clock_bounds().is_valid() {
                return Err(Reason::Unavailable(Empty {}));
            }
            let page = typed_read_page(cut, &read, Some(evidence), Some(&[]), &tokens).await?;
            crate::protocol::pages::bounded_read_page(page, crate::protocol::change_feed::MAX_GRPC_MESSAGE_BYTES as u64)
        }.await;
        // The hold and the authority are confirmed again after the read, so a page never outlives either; the page is
        // released by the authority confirmed then.
        let current = async {
            self.heads.access.confirm_sealed_hold(reader, &pool, admitted).await.map_err(sealed_error())?;
            self.confirm_reader(id, admitted, &pool, &scope).await?;
            self.sealed_read_release(id).await?;
            let page = sealed.clear_family(page).await.map_err(|error| refusal(&error))?;
            Ok(page)
        }.await;
        let page = match current {
            Ok(current) => current,
            Err(refusal) => {
                request.work.discard();
                return Err(refusal);
            }
        };
        page.transpose()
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
    let evidence = if answered == 0 {
        cut_evidence(None, None)
    } else {
        use rtdb_database::serving::CutOpening;
        let opening = sealed.cut_opening(answered).await.map_err(|error| cut_refusal(&error, cut))?;
        match opening {
            // The birth record opens the cut its database was born at. It signs no earlier one.
            Some(CutOpening::Birth(birth)) => birth_cut_evidence(&birth).map_err(|error| refusal(&error))?,
            Some(CutOpening::Inherited { through, .. }) => {
                return Err(Reason::CutUnsealable(proto::CutUnsealable {
                    cut: Some(cut.clone()), inherited_through: Some(through.0),
                }));
            }
            Some(CutOpening::Frame(exact)) if exact.frame.opening.header.requires_extension() => {
                return Err(Reason::CertificateRequired(proto::CertificateRequired { cut: Some(cut.clone()) }));
            }
            opening => {
                let exact = opening.and_then(CutOpening::into_frame);
                let digest = exact.as_ref().map(|exact| exact.digest());
                let (seal, frame, _) = frame_sealed_exactly(exact, cut)?;
                proto::ReadCutEvidence { frame: Some(frame), ..cut_evidence(digest, Some(seal)) }
            }
        }
    };
    Ok(evidence)
}
