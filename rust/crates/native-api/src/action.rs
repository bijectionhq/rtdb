use arrow_flight::sql::Any;
use bytes::Bytes;
use prost::{Message, Name};
use tonic::Status;

use crate::error;

pub const CAPABILITIES: &str = "rtdb.v1.Capabilities";
pub const MANAGED_WORKLOAD: &str = "rtdb.v1.ManagedWorkload";
pub const MANAGED_CREATE: &str = "rtdb.admin.v1.CreateDeployment";
pub const TRANSACT: &str = "rtdb.v1.Transact";
pub const TX_STATUS: &str = "rtdb.v1.TxStatus";
pub const OFFER_DECISION_CLOCK: &str = "rtdb.v1.OfferDecisionClock";
pub const RETIRED_BRANCH_ACTIONS: [&str; 3] = [
    "rtdb.v1.OriginalFamilyLanding",
    "rtdb.v1.ManagedOriginalFamilyReadback",
    "rtdb.v1.OriginalPrivateReplay",
];
pub const ACTIONS: [&str; 6] = [
    CAPABILITIES,
    OPEN_EXACT_READ,
    CLOSE_EXACT_READ,
    TRANSACT,
    TX_STATUS,
    MANAGED_WORKLOAD,
];

pub const OPEN_EXACT_READ: &str = "rtdb.v1.OpenExactRead";
pub const CLOSE_EXACT_READ: &str = "rtdb.v1.CloseExactRead";
pub const PREPARE_FUNDED_APPOINTMENT: &str = "rtdb.v1.PrepareFundedAppointment";
pub const ACTIVATE_FUNDED_APPOINTMENT: &str = "rtdb.v1.ActivateFundedAppointment";
pub const CUSTODY_RELEASE: &str = "rtdb.custody.v1.Release";
pub const SCOPED_HOLD: &str = "rtdb.v1.ScopedHold";

pub enum Ticket {
    Query(Bytes),
    Changes(Bytes),
}

pub fn decode_ticket(bytes: &Bytes) -> Option<Ticket> {
    let envelope = Any::decode(bytes.clone()).ok()?;
    match envelope.type_url.rsplit_once('/')?.1 {
        "rtdb.v1.QueryRequest" => Some(Ticket::Query(envelope.value)),
        "rtdb.v1.ChangesRequest" => Some(Ticket::Changes(envelope.value)),
        _ => None,
    }
}


pub fn is_admin_action(name: &str) -> bool {
    name.starts_with("rtdb.admin.v1.")
}

pub fn is_action(name: &str) -> bool {
    ACTIONS.contains(&name) || name == CUSTODY_RELEASE || name == SCOPED_HOLD
        || RETIRED_BRANCH_ACTIONS.contains(&name) || is_admin_action(name)
}

pub fn requests_funded_offer(name: &str) -> bool {
    matches!(name, OFFER_DECISION_CLOCK | PREPARE_FUNDED_APPOINTMENT | ACTIVATE_FUNDED_APPOINTMENT)
}

pub fn decode_action_body<M: Message + Default + Name>(bytes: Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|_| error::incorrect("Invalid protobuf request"))
}
