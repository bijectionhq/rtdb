//! Typed snapshot reads of a terminally sealed database (`rtdb.data.v1.Data/SealedRead`): a range split's sealed parent
//! answers the typed queries a live database answers, at an exact cut from its pinned floor through its terminal cut,
//! for the length of its terminal retention hold (round-30 J8b). A Capture snapshot epoch taken before a split
//! finishes here; new epochs open on the children.

use rtdb_database::feeds::AdapterRows;
use rtdb_value::error::{Kind, NotFoundKind};
use rtdb_auth::AnswerRelease;
use rtdb_value::labels::ReaderScope;

use crate::protocol::pages::{birth_cut_evidence, cut_evidence, frame_sealed_exactly, typed_read_page};

use super::sealed_changes::{cut_refusal, sealed_error};
use super::*;

impl BoundHeads {
    pub(super) async fn sealed_snapshot_read(&self, request: DecodedSealedRead) -> Reply<(Cleared<proto::ReadPage>, AnswerRelease)> {
        let id = uuid::Uuid::from_bytes(request.database.0);
        let queries = request.queries;
        let (pool, scope) = self.sealed_read_scope(id).await?;
        if scope != ReaderScope::Unrestricted && queries.iter().flat_map(|query| query.query.predicates()).any(|predicate| predicate.every_place()) {
            return Err(Reason::Unauthorized(Default::default()));
        }
        let reader = self.heads.sealed_changes_reader.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let sealed = self.heads.access.open_sealed_changes(reader, &pool, id).await.map_err(sealed_error())?;
        let tokens = sealed.read_tokens();
        let queries = crate::protocol::read_cursors::open_section_cursors(queries, &tokens).await?;
        let at = request.at;
        let named = proto::Cut { database_id: Bytes::copy_from_slice(&request.database.0), position: at, time_micros: None };
        if at > sealed.terminal() {
            return Err(Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(named), inherited_through: None }));
        }
        if at < sealed.pinned_floor().position {
            return Err(Reason::CutRetired(proto::refusal::CutRetired { cut: Some(named) }));
        }
        sealed.head().check_not_undone(at).map_err(|error| refusal(&error))?;
        let page = async {
            let mut read = AdapterRows::read_typed_columnar_bounded(
                sealed.head(), &sealed.files(), &queries, Some(at), &scope, false, request.max_page_bytes, request.work.clone(),
            ).await.map_err(|error| {
                if error.is(&Kind::NotFound(NotFoundKind::CutRetired)) {
                    Reason::CutRetired(proto::refusal::CutRetired { cut: Some(named.clone()) })
                } else {
                    refusal(&error)
                }
            })?;
            let cut = crate::protocol::pages::read_cut(request.database, &read)?;
            let evidence = if cut.position == 0 {
                cut_evidence(None, None)
            } else {
                use rtdb_writer::cut_evidence::CutOpening;
                let opening = sealed.cut_opening(cut.position).await.map_err(|error| cut_refusal(&error, &cut))?;
                match opening {
                    // The birth record opens the cut its database was born at. It signs no earlier one.
                    Some(CutOpening::Birth(birth)) => birth_cut_evidence(&birth).map_err(|error| refusal(&error))?,
                    Some(CutOpening::Inherited { through, .. }) => {
                        return Err(Reason::CutUnsealable(proto::refusal::CutUnsealable {
                            cut: Some(cut.clone()), inherited_through: Some(through.0),
                        }));
                    }
                    Some(CutOpening::Frame(exact)) if exact.frame.opening.header.requires_extension() => {
                        return Err(Reason::CertificateRequired(proto::refusal::CertificateRequired { cut: Some(cut.clone()) }));
                    }
                    opening => {
                        let exact = opening.and_then(CutOpening::into_frame);
                        let digest = exact.as_ref().map(|exact| exact.digest());
                        let (seal, frame, _) = frame_sealed_exactly(exact, &cut)?;
                        proto::ReadCutEvidence { frame: Some(frame), ..cut_evidence(digest, Some(seal)) }
                    }
                }
            };
            if request.require_audit_proof {
                if cut.position == 0 && read.answers.iter().all(|a| matches!(a.answer, rtdb_typed::query::Answer::Rows { ref rows, .. } if rows.is_empty())) {
                    read.audit = Some(rtdb_history::audit::ReadAuditEvidence {
                        cut_frame: None,
                        quorum_anchor: None,
                        row_proofs: Vec::new(),
                    });
                } else {
                    return Err(Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: Some(cut.clone()) }));
                }
            }
            let mut page = typed_read_page(cut, &read, Some(evidence), &[], &tokens).await?;
            if let Some(cut) = page.cut.as_ref() {
                let bounds = sealed.fleet_clock_bounds();
                if !bounds.is_valid() {
                    return Err(Reason::Unavailable(Empty {}));
                }
                page.clock_bounds = Some(if let Some(capability) = self.principal.capability() {
                    let signer = capability.pool_signer().ok_or(Reason::Unavailable(Empty {}))?;
                    rtdb_adapter_api::evidence::clock_bounds::seal(
                        bounds, cut, capability.cell().as_str(), capability.pool().as_str(), &signer,
                    ).map_err(|error| refusal(&error))?
                } else {
                    rtdb_adapter_api::evidence::clock_bounds::encode_unsealed(bounds)
                        .map_err(|error| refusal(&error))?
                });
            }
            crate::protocol::pages::bounded_read_page(page, request.max_page_bytes)
        }.await;
        // The hold and the authority are confirmed again after the read, so a page never outlives either; the page is
        // released by the authority confirmed then.
        let current = async {
            self.heads.access.confirm_sealed_hold(reader, &pool, id).await.map_err(sealed_error())?;
            if self.sealed_read_scope(id).await? != (pool, scope) {
                return Err(Reason::Unavailable(Empty {}));
            }
            let release = self.sealed_read_release(id).await?;
            let page = sealed.clear_family(Some(&request.work), page).await.map_err(|error| refusal(&error))?;
            Ok((page, release))
        }.await;
        let (page, release) = match current {
            Ok(current) => current,
            Err(refusal) => {
                request.work.discard();
                return Err(refusal);
            }
        };
        page.transpose().map(|page| (page, release))
    }
}
