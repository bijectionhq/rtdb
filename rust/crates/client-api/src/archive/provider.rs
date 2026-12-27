//! What an implementation of [`ArchiveSource`](super::ArchiveSource) needs beside it. `rtdb-embedded` and `rtdb-client` are the
//! two, and a caller of an archive uses nothing here.
use rtdb_history::archive::Refusal;
use rtdb_typed::replication::observation::{self, Captured, HostedCapture, Request};

use super::{ArchiveError, ArchiveReply, ArchiveRequest, Digest};

/// The request as the storage engine reads it.
pub fn request(request: &ArchiveRequest) -> &Request { &request.0 }

/// The request as `ObserveTransitions` carries it.
pub fn encode(request: &ArchiveRequest) -> Result<Vec<u8>, ArchiveError> { Ok(observation::encode(&request.0)?) }

/// The answer of a source in this process, which holds its writer. `closure_revision` is that of the same hold.
pub fn admit(request: &ArchiveRequest, captured: Captured, closure_revision: Digest) -> Result<ArchiveReply, ArchiveError> {
    captured.check(&request.0)?;
    Ok(ArchiveReply { captured, closure_revision })
}

/// The answer that `ObserveTransitions` carried. Verify the statement of the pool over `bytes` first.
pub fn decode(request: &ArchiveRequest, bytes: &[u8]) -> Result<ArchiveReply, ArchiveError> {
    let hosted: HostedCapture = observation::from_wire(bytes)?;
    hosted.check(&request.0)?;
    Ok(ArchiveReply { captured: hosted.capture, closure_revision: hosted.closure_revision })
}

/// The error for a refusal of the storage engine.
pub fn refused(refusal: Refusal) -> ArchiveError { refusal.into() }
