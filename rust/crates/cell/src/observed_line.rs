//! Which position of a database line its versions lie at.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod observed_line_step;

use logkeeper_contract::{Lsn, NO_ROOT};
use logkeeper_proto::{Cause, Head};
use rtdb_fold_persisted::durable_roots::{ColdRoot, StoredRoots};
use rtdb_frame_evidence::frame_header::FrameCoordinates;
use rtdb_log::{DatabaseLog, log_error, scoped_head::HeadObservation};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};

use observed_line_step::{HeadLineKind, ObservedLineSource, observed_line_source};

/// The line of the database whose head is `observed` ([`crate::head_access::HeadAccess::version_line`]). `roots` holds the root objects of its pool.
pub(crate) async fn observed_line(
    log: &DatabaseLog, observed: &HeadObservation, roots: Option<&UnitStore>,
) -> Result<Option<FrameCoordinates>> {
    let birth = observed.birth(&log.db).map_err(log_error)?;
    match (observed_line_source(birth.is_some(), head_line_kind(&observed.head.value)), birth, &observed.head.value) {
        (ObservedLineSource::SignedBirth, Some(birth), _) => birth.version_line(log.facts()).map(Some),
        (ObservedLineSource::FirstFrame, _, Head::Open { genesis, .. }) => log.first_frame_line(genesis).await,
        (ObservedLineSource::DecodeRoot, ..) => {
            let roots = roots.ok_or_else(|| Anomaly::from_code(
                rtdb_erasure::errors::SEAL_UNAVAILABLE, "The root that the database was born on is not readable here",
            ))?;
            let image = StoredRoots(roots).image_of_head(&log.db, &observed.head).await?
                .ok_or_else(|| log_error(Cause::Corrupted))?;
            birth_root_line(&image.decode()?).map(Some)
        }
        _ => Ok(None),
    }
}

fn head_line_kind(head: &Head) -> HeadLineKind {
    match head {
        Head::Open { .. } => HeadLineKind::Hot,
        Head::Sealed { .. } => HeadLineKind::Cold,
        Head::Ended { cut, .. } if cut.opaque_root_digest == NO_ROOT => HeadLineKind::EndWithoutRoot,
        Head::Ended { .. } => HeadLineKind::EndWithRoot,
    }
}

fn birth_root_line(root: &ColdRoot) -> Result<FrameCoordinates> {
    match root {
        ColdRoot::Imported(imported) => FrameCoordinates::aligned_at(Lsn(0), imported.birth_version()),
        ColdRoot::Fork(fork) => fork.line(),
        ColdRoot::Empty { .. } => Ok(FrameCoordinates::default()),
        // A flushed root follows a commit, whose writer put the birth into the head first.
        ColdRoot::Root(_) => Err(log_error(Cause::Unreachable)),
    }
}
