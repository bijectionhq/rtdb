//! Logkeeper fault injection and deterministic I/O effects for RTDB tests.

use std::sync::Arc;

pub use journal_history::{
    KeeperId, Signer,
    attest::{Anchor, RosterEntry},
    kernel::{Caller, Entry, IdentityId, Member, Params, Q_CELL_MS, Role},
    stamp::Stamp as SignedKeeperStamp,
};
#[cfg(any(test, feature = "dst"))]
pub use signed_logkeeper::stream::testing::dst;
pub use signed_logkeeper::stream::{
    archive::{Archive, ArchiveConfig, MemoryStore, ObjectStore},
    journal::{kernel::init as init_keeper_journal, sign_possession},
    keeper::{HistoryKeys, KernelKeeper, KernelKeeperConfig, Outputs},
    kwire::{KReply, KRequest, Reply, Request, Transport, TransportError},
    testing::{Call, Fault, FaultJournal},
    writer::Network,
};

use crate::{CellLimits, JournalId, Keepers, Scope};

/// Open the real keeper client on a fixture's authenticated transport and anchors.
/// The fixture owns the scheduler and can mount its media and clock outputs on the keepers.
/// Supply the cell and pool authenticated by the transport as `scope`, and the configured
/// anchor for `home` in `network`.
pub fn open_keeper_network(
    home: JournalId,
    scope: Scope,
    limits: CellLimits,
    network: Network,
) -> Keepers {
    let keepers = Arc::new(signed_logkeeper::stream::writer::Keepers::open(
        home, network,
    ));
    Keepers {
        journal: keepers.clone(),
        node: keepers.node(),
        keepers: Some(keepers),
        home,
        scope,
        limits,
    }
}
