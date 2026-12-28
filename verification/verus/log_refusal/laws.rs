//! What the codes of a refused and of an unsettled mutation say together.

use crate::{error::Anomaly, refusal_step::{MutationError, StorageRefusal}};
use vstd::prelude::*;

verus! {

/// The names that the laws below hold apart.
proof fn spellings()
    ensures
        "rtdb/log-unavailable"@ != "rtdb.multi/log-unknown"@,
        "rtdb/writer-fenced"@ != "rtdb.multi/log-unknown"@,
        "rtdb/log-conflict"@ != "rtdb.multi/log-unknown"@,
        "rtdb/end-mismatch"@ != "rtdb.multi/log-unknown"@,
        "rtdb/log-record-too-large"@ != "rtdb.multi/log-unknown"@,
        "rtdb/segment-needed"@ != "rtdb.multi/log-unknown"@,
        "rtdb/unknown-database"@ != "rtdb.multi/log-unknown"@,
        "rtdb/database-exists"@ != "rtdb.multi/log-unknown"@,
        "rtdb.multi/log-refused-incorrect"@ != "rtdb.multi/log-unknown"@,
        "rtdb/log-format"@ != "rtdb.multi/log-unknown"@,
        "rtdb/log-scope"@ != "rtdb.multi/log-unknown"@,
        "rtdb.multi/log-refused-not-found"@ != "rtdb.multi/log-unknown"@,
        "rtdb/log-corrupted"@ != "rtdb.multi/log-unknown"@,
        "rtdb/log-unavailable"@ != "rtdb/writer-fenced"@,
        "rtdb/log-conflict"@ != "rtdb/writer-fenced"@,
        "rtdb/end-mismatch"@ != "rtdb/writer-fenced"@,
        "rtdb/log-record-too-large"@ != "rtdb/writer-fenced"@,
        "rtdb/segment-needed"@ != "rtdb/writer-fenced"@,
        "rtdb/unknown-database"@ != "rtdb/writer-fenced"@,
        "rtdb/database-exists"@ != "rtdb/writer-fenced"@,
        "rtdb.multi/log-refused-incorrect"@ != "rtdb/writer-fenced"@,
        "rtdb/log-format"@ != "rtdb/writer-fenced"@,
        "rtdb/log-scope"@ != "rtdb/writer-fenced"@,
        "rtdb.multi/log-refused-not-found"@ != "rtdb/writer-fenced"@,
        "rtdb/log-corrupted"@ != "rtdb/writer-fenced"@,
{
    reveal_strlit("rtdb/log-unavailable");
    reveal_strlit("rtdb/writer-fenced");
    reveal_strlit("rtdb/log-conflict");
    reveal_strlit("rtdb/end-mismatch");
    reveal_strlit("rtdb/log-record-too-large");
    reveal_strlit("rtdb/segment-needed");
    reveal_strlit("rtdb/unknown-database");
    reveal_strlit("rtdb/database-exists");
    reveal_strlit("rtdb.multi/log-refused-incorrect");
    reveal_strlit("rtdb/log-format");
    reveal_strlit("rtdb/log-scope");
    reveal_strlit("rtdb.multi/log-refused-not-found");
    reveal_strlit("rtdb/log-corrupted");
    reveal_strlit("rtdb.multi/log-unknown");
    assert("rtdb/log-unavailable"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/writer-fenced"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/log-conflict"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/end-mismatch"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/log-record-too-large"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/segment-needed"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/unknown-database"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/database-exists"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb.multi/log-refused-incorrect"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/log-format"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/log-scope"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb.multi/log-refused-not-found"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/log-corrupted"@.len() != "rtdb.multi/log-unknown"@.len());
    assert("rtdb/log-unavailable"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb/log-conflict"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb/end-mismatch"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb/log-record-too-large"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb/segment-needed"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb/unknown-database"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb/database-exists"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb.multi/log-refused-incorrect"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb/log-format"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb/log-scope"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb.multi/log-refused-not-found"@.len() != "rtdb/writer-fenced"@.len());
    assert("rtdb/log-corrupted"@[5] != "rtdb/writer-fenced"@[5]);
}

/// Nobody reads a mutation without a confirmed outcome as a refusal, whichever refusal it is held against.
fn doubt_is_no_refusal(reason: StorageRefusal) -> (out: (Anomaly, Anomaly))
    ensures out.0.code.name@ != out.1.code.name@,
{
    let refused = MutationError::Refused(reason).anomaly();
    let unknown = MutationError::Unknown.anomaly();
    proof { spellings(); }
    (refused, unknown)
}

/// A fenced writer has a code of its own, so no other refusal ends its tenure.
fn only_a_fence_reads_as_one(reason: StorageRefusal) -> (out: Anomaly)
    ensures out.code.name@ == "rtdb/writer-fenced"@ <==> reason is Fenced,
{
    proof { spellings(); }
    reason.anomaly()
}

}
