//! Which transaction may go on to the writer with the Permit that admitted its writes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A client tag speaks for a write only beside the record of the Permit that admitted it.
// lean-link: session_admission
pub(super) open spec fn vouched(recorded: bool, tagged: bool) -> bool { tagged ==> recorded }

}

/// Whether a request carries a client tag that no Permit stands behind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !vouched(recorded, tagged)))]
// lean-link: session_admission = RTDB.Query.ExplicitSession.missingPermit
pub(super) fn is_unrecorded(recorded: bool, tagged: bool) -> bool {
    tagged && !recorded
}

/// The provenance to order a request with. `Err` where the request must be refused before it is ordered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> vouched(provenance is Some, tagged),
    out matches Ok(kept) ==> kept == provenance,
))]
pub(super) fn admitted<P>(provenance: Option<P>, tagged: bool) -> Result<Option<P>, ()> {
    if is_unrecorded(provenance.is_some(), tagged) { Err(()) } else { Ok(provenance) }
}

#[cfg(test)]
#[test]
fn only_a_tag_without_its_permit_is_refused() {
    assert_eq!(admitted(Some(7), true), Ok(Some(7)));
    assert_eq!(admitted(Some(7), false), Ok(Some(7)));
    assert_eq!(admitted(None::<u8>, false), Ok(None));
    assert_eq!(admitted(None::<u8>, true), Err(()));
}
