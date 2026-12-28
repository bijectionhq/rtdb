use rtdb_reclaim_ledger::collection::TrimRefusal;
use rtdb_value::error::{Anomaly, Kind, RouteRefusal};

pub fn not_seat() -> Anomaly {
    Anomaly::from_code(Kind::Route(RouteRefusal::NotSeat).code(), "The seat publishes no speculative head")
}

pub(super) fn order_error(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message)
}

fn kept_reason(refusal: TrimRefusal) -> &'static str {
    match refusal {
        TrimRefusal::Unregistered => "The root register does not select the checkpoint that replaces these records",
        TrimRefusal::Unnamed => "The head no longer names the checkpoint that replaces these records",
    }
}

pub(super) fn records_kept(refusal: TrimRefusal) -> Anomaly {
    Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED, kept_reason(refusal))
}
