//! Bind the request while the transaction still carries its receipt namespace.
//! Serialize the waiting request only after the inexpensive checks agree.

#![allow(unexpected_cfgs)]

use rtdb_tx::transact::CanonicalRequest;
use rtdb_value::{coord::Cut, retry_identity::{RetryIdentity, same_slot}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct Request<'a, B> {
    pub(crate) key: &'a RetryIdentity,
    pub(crate) namespace: Option<[u8; 32]>,
    pub(crate) admission: Option<&'a [u8]>,
    pub(crate) body: B,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn bound<F>(
        database: [u8; 16], version: u64, basis: Cut, request_only: bool,
        staged: Request<Option<&CanonicalRequest>>, waiter: Request<F>, encoded: Option<CanonicalRequest>,
    ) -> bool {
        &&& !request_only && basis.database.0 == database && basis.version.0 == version
        &&& staged.key.wire() == waiter.key.wire()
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
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a@ == b@)))]
fn same_bytes(a: &[u8], b: &[u8]) -> bool {
    let same = a == b;
    #[cfg(verus_keep_ghost)]
    proof! { assert(same == (a@ =~= b@)); }
    same
}

/// All stored evidence is binding. A refusal with no application event may
/// omit the admission. Both sides must still carry the same canonical body.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(waiter.body, ()),
        forall|r: Option<CanonicalRequest>| #[trigger] call_ensures(waiter.body, (), r) ==> r == encoded@,
    ensures out == bound(database, version, basis, request_only, *staged, *waiter, encoded@),
))]
pub(crate) fn matches<F: Fn() -> Option<CanonicalRequest>>(
    database: [u8; 16], version: u64, basis: Cut, request_only: bool,
    staged: &Request<Option<&CanonicalRequest>>, waiter: &Request<F>,
    #[cfg(verus_keep_ghost)] encoded: Ghost<Option<CanonicalRequest>>,
) -> bool {
    if request_only || !basis.is_at(database, version)
        || !same_slot(waiter.key.as_bytes(), waiter.namespace, staged.key.as_bytes(), staged.namespace)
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
    let body = request.canonical_request().unwrap();
    let database = [3; 16];
    let basis = Cut::new(database, 7);
    let staged = Request {
        key: &request.key, namespace: Some([4; 32]), admission: Some(&[1, 2]), body: Some(&body),
    };
    let waiter = Request {
        key: &request.key, namespace: Some([4; 32]), admission: Some(&[1, 2]),
        body: || request.canonical_request().ok(),
    };
    assert!(matches(database, 7, basis, false, &staged, &waiter));
    assert!(!matches(database, 7, basis, true, &staged, &waiter));
    assert!(!matches(database, 8, basis, false, &staged, &waiter));
    let changed = Request { admission: Some(&[2, 1]), ..waiter };
    assert!(!matches(database, 7, basis, false, &staged, &changed));
    let absent = Request { admission: None, ..changed };
    assert!(!matches(database, 7, basis, false, &staged, &absent));
}
