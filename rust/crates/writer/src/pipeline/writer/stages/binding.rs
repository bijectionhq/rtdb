//! Bind the request while the transaction still carries its receipt namespace.
//! Serialize the waiting request only after the inexpensive checks agree.

#![allow(unexpected_cfgs)]

use rtdb_tx::transact::RecordedRequest;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_domain::retry_identity::{RetryIdentity, same_slot};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct Request<'a, T, B> {
    pub(crate) source: &'a T,
    pub(crate) namespace: Option<[u8; 32]>,
    pub(crate) admission: Option<&'a [u8]>,
    pub(crate) body: B,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn bound<F>(
        database: [u8; 16], version: u64,
        staged: Request<Receipt, Option<&RecordedRequest>>, waiter: Request<RetryIdentity, F>, encoded: Option<RecordedRequest>,
    ) -> bool {
        &&& !staged.source.request_local()
        &&& staged.source.basis.database.0 == database && staged.source.basis.version.0 == version
        &&& staged.source.key.wire() == waiter.source.wire()
        &&& staged.namespace == waiter.namespace
        &&& match staged.admission {
            None => true,
            Some(a) => waiter.admission matches Some(b) && a@ == b@,
        }
        &&& match (staged.body, encoded) {
            (Some(a), Some(b)) => a.wire() == b.wire(),
            _ => false,
        }
    }

    pub(crate) open spec fn encodes_body<F: Fn() -> Option<RecordedRequest>>(
        body: F, encoded: Option<RecordedRequest>,
    ) -> bool {
        forall|r: Option<RecordedRequest>| #[trigger] call_ensures(body, (), r) ==> r == encoded
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a@ == b@)))]
fn same_bytes(a: &[u8], b: &[u8]) -> bool {
    let same = a == b;
    #[cfg(verus_keep_ghost)]
    proof! { assert(same == (a@ =~= b@)); }
    same
}

/// All stored evidence is binding. A refusal with no application event may
/// omit the admission. Both sides must still carry the same recorded body.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(waiter.body, ()),
    ensures
        forall|encoded: Option<RecordedRequest>| #[trigger] encodes_body(waiter.body, encoded) ==>
            out == bound(database, version, *staged, *waiter, encoded),
))]
pub(crate) fn matches<F: Fn() -> Option<RecordedRequest>>(
    database: [u8; 16], version: u64,
    staged: &Request<Receipt, Option<&RecordedRequest>>, waiter: &Request<RetryIdentity, F>,
) -> bool {
    if !staged.source.original_at(database, version)
        || !same_slot(waiter.source.as_bytes(), waiter.namespace, staged.source.key.as_bytes(), staged.namespace)
    {
        return false;
    }
    if let Some(recorded) = staged.admission {
        let Some(submitted) = waiter.admission else { return false; };
        if !same_bytes(recorded, submitted) { return false; }
    }
    let Some(recorded) = staged.body else { return false; };
    let Some(submitted) = (waiter.body)() else { return false; };
    same_bytes(recorded.as_bytes(), submitted.as_bytes())
}

#[test]
fn the_recorded_request_must_be_original_and_keep_its_admission() {
    let request = crate::pipeline::tests::put(9, 1, "recorded");
    let body = RecordedRequest::refused(&request).unwrap();
    let database = [3; 16];
    let original = Receipt {
        key: request.key.clone(),
        basis: rtdb_value::coord::Cut::new(database, 7),
        system_time: rtdb_value::timestamp::Timestamp(17),
        outcome: rtdb_tx_contract::transaction_api::settlement::Outcome::Then,
        replayed: false,
        erasure: None, adapter: None, reservation_guard: None,
        cancelled_deadlines: Vec::new(), admission: None, decision: None,
    };
    let replayed = Receipt { replayed: true, ..original.clone() };
    let staged = Request {
        source: &original, namespace: Some([4; 32]), admission: Some(&[1, 2]), body: Some(&body),
    };
    let waiter = Request {
        source: &request.key, namespace: Some([4; 32]), admission: Some(&[1, 2]),
        body: || RecordedRequest::refused(&request).ok(),
    };
    assert!(matches(database, 7, &staged, &waiter));
    assert!(!matches(database, 7, &Request { source: &replayed, ..staged }, &waiter));
    assert!(!matches(database, 8, &staged, &waiter));
    let changed = Request { admission: Some(&[2, 1]), ..waiter };
    assert!(!matches(database, 7, &staged, &changed));
    let absent = Request { admission: None, ..changed };
    assert!(!matches(database, 7, &staged, &absent));
}
