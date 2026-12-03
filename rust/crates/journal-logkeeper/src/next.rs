//! RTDB's serving boundary for the Logkeeper kernel journal.

use std::io;

pub use kernel_contract::next::{
    BoxFuture, Epoch, Genesis, Guard, Identity, Journal, JournalError, Lsn, Mode, Page, Reader,
    Result, StreamId, Tenure, View,
};
pub use kernel_history::kernel::{IdentityId, Params};

mod client;
mod keyed;
mod port;
mod proof;
mod stamp;
pub use client::{Credentials, JournalClient, KernelJournal};
pub use keyed::KeyedNamespace;
pub use port::StreamLog;
pub use proof::{
    Archive, Authority, Cut, Inclusion, JournalTrustAnchor, MemberBound, Stamp, VerifiedArchive,
    VerifiedChain, VerifiedCut, VerifiedLeaf, VerifiedStamps, verify_archive, verify_authority,
    verify_cut, verify_cut_with_genesis, verify_end, verify_inclusion, verify_stamps,
};
pub use stamp::{KeeperId, KeeperTransport, stamp};

/// Require a positive Writer quiet period and four such periods of custody quiet time.
pub fn validate_takeover_quiet(params: Params, writer_quiet_ms: u64) -> io::Result<()> {
    if writer_quiet_ms == 0 || writer_quiet_ms > params.quiet_ms / 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Writer quiet must be positive and at most one quarter of custody quiet",
        ));
    }
    Ok(())
}

/// Observe a stream for serving. An ended stream returns its final size as `Ended`.
/// Disposal and historical replay can use `Reader::head` to inspect the terminal view.
pub async fn active_head(reader: &dyn Reader, stream: StreamId, mode: Mode) -> Result<View> {
    live_view(reader.head(stream, mode).await?)
}

fn live_view(view: View) -> Result<View> {
    if view.ended {
        return Err(JournalError::Ended { size: view.head });
    }
    Ok(view)
}

/// Acquire a serving seal and confirm that the same session still holds it.
/// Use `Journal::seal` for terminal maintenance, where a seal can succeed after `End`.
pub async fn seal_active(
    journal: &dyn Journal,
    stream: StreamId,
    epoch: Epoch,
    guard: Guard,
) -> Result<View> {
    seal_and_head(journal, stream, epoch, guard)
        .await
        .map(|(_, view)| view)
}

async fn seal_and_head(
    journal: &dyn Journal,
    stream: StreamId,
    epoch: Epoch,
    guard: Guard,
) -> Result<(Lsn, View)> {
    let adopted = journal.seal(stream, epoch, guard).await?;
    let view = journal.head(stream, Mode::Linearizable).await?;
    confirm_serving_seal(epoch, adopted, view).map(|view| (adopted, view))
}

pub(crate) fn confirm_serving_seal(epoch: Epoch, adopted: Lsn, view: View) -> Result<View> {
    let view = live_view(view)?;
    if view.head < adopted {
        return Err(JournalError::Corrupted);
    }
    match (view.epoch, view.tenure, view.mine) {
        (Some(current), Some(Tenure::Writer), true) if current == epoch => Ok(view),
        (Some(current), Some(tenure), _) if current >= epoch => {
            Err(JournalError::Fenced { current, tenure })
        }
        _ => Err(JournalError::Unavailable),
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "dst"))]
mod dst;
#[cfg(all(test, feature = "dst"))]
mod handoff;
#[cfg(all(test, feature = "dst"))]
mod loopback;
