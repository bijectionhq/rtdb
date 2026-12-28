use std::{sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_history::attachment::placement::AttachmentGeneration;
use rtdb_trust::principal::Principal;

use crate::{
    attached_session::AttachedSession,
    node_runtime::{Database, Node},
    txn::ClientKey,
};

/// What a commit submits under: its transaction's client key, if it declared one, and the statement timeout bounding
/// its resubmissions.
#[derive(Clone, Debug, Default)]
pub(crate) struct CommitKey {
    pub(crate) key: Option<ClientKey>,
    pub(crate) statement_timeout: Option<Duration>,
}

/// A session's placed database on its node: the principal it admits, the placement its reopens continue, and the reads,
/// writes and clocks its statements take.
pub struct SessionPlacement {
    pub(crate) node: Node,
    pub(crate) identity: Arc<Principal>,
    pub(crate) database: String,
    pub(crate) placement: AttachedSession<Database, AttachmentGeneration>,
    pub(crate) memory: Arc<MemoryBudget>,
}
