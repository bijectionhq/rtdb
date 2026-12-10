//! Typed snapshot reads of a terminally sealed database (`rtdb.data.v1.Data/SealedRead`): a range split's sealed parent
//! answers the typed queries a live database answers, at an exact cut from its pinned floor through its terminal cut,
//! for the length of its terminal retention hold (round-30 J8b). A Capture snapshot epoch taken before a split
//! finishes here; new epochs open on the children.

use rtdb_database::feeds::read_typed;
use rtdb_value::error::{Kind, NotFoundKind};

use crate::protocol::pages::{cut_evidence, sealed_exactly, typed_read_page};
use rtdb_adapter_api::typed as typed_wire;

use super::sealed_changes::sealed_error;
use super::*;

impl BoundHeads {
    pub(super) async fn sealed_snapshot_read(&self, request: proto::SealedReadRequest) -> Reply<proto::ReadPage> {
        let id = uuid::Uuid::from_slice(&request.database_id).map_err(|_| Reason::InvalidRequest(Empty {}))?;
        let queries = typed_wire::queries(&request.queries)
            .map_err(|_| Reason::InvalidPredicate(Empty {}))?;
        // A selection of every place is granted only to the database's writer epoch, which a sealed read never binds.
        if queries.iter().any(|query| query.query.predicate.every_place()) {
            return Err(Reason::Unauthorized(Default::default()));
        }
        let tables: Vec<_> = queries.iter().map(|query| query.query.predicate.table.table_ref()).collect();
        let (pool, scope) = self.sealed_read_scope(id).await?;
        let reader = self.heads.sealed_changes_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
        let sealed = self.heads.access.open_sealed_changes(reader, &pool, id).await.map_err(sealed_error)?;
        let tokens = sealed.read_tokens();
        let queries = crate::protocol::read_cursors::open_section_cursors(queries, &tokens).await?;
        let at = request.at;
        let named = proto::Cut { database_id: request.database_id.clone(), position: at, time_micros: None };
        if at > sealed.terminal() {
            return Err(Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(named) }));
        }
        if at < sealed.pinned_floor().position {
            return Err(Reason::CutRetired(proto::refusal::CutRetired { cut: Some(named) }));
        }
        sealed.head().check_not_undone(at).map_err(|error| refusal(&error))?;
        let read = read_typed(sealed.head(), &sealed.files(), &queries, Some(at), &scope).await.map_err(|error| {
            if error.is(&Kind::NotFound(NotFoundKind::CutRetired)) {
                Reason::CutRetired(proto::refusal::CutRetired { cut: Some(named.clone()) })
            } else {
                refusal(&error)
            }
        })?;
        let cut = crate::protocol::pages::read_cut(rtdb_value::coord::DatabaseId(*id.as_bytes()), &read);
        let evidence = if cut.position == 0 {
            cut_evidence(None, None)
        } else {
            let digest = sealed.frame_digest(cut.position).await.map_err(|error| refusal(&error))?;
            let exact = sealed.exact_seal(cut.position).await.map_err(|error| {
                if error.is(&Kind::NotFound(NotFoundKind::CutUnsealable)) {
                    Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut.clone()) })
                } else {
                    refusal(&error)
                }
            })?;
            cut_evidence(Some(digest), Some(sealed_exactly(exact, &cut)?))
        };
        let page = typed_read_page(cut, &read, &tables, Some(evidence), request.preparation_estimate, &[], &tokens).await?;
        // The hold and the authority are confirmed again after the read, so a page never outlives either.
        self.heads.access.confirm_sealed_hold(reader, &pool, id).await.map_err(sealed_error)?;
        if self.sealed_read_scope(id).await? != (pool, scope) {
            return Err(Reason::Unavailable(Empty {}));
        }
        sealed.check_family_closure().await.map_err(|error| refusal(&error))?;
        Ok(page)
    }
}
