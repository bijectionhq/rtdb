// Which peers the member records never admit.
use crate::peer_step::{admits, lease_runs, may_look_up, AdmitAs, Certificate, Place, Recorded};
use vstd::prelude::*;

verus! {

/// No record of another cell admits a peer, and none is read for one.
pub fn a_peer_of_another_cell_is_never_looked_up(admit: AdmitAs, certificate: Certificate) {
    let out = may_look_up(admit, Place::AnotherCell, certificate);
    assert(!out);
}

/// A process whose key is not the recorded one does not count as the writer, live as the record may be.
pub fn a_writer_with_another_key_is_refused(certificate: Certificate, live: bool) {
    let out = admits(AdmitAs::Writer, certificate, Recorded::Writer { same_key: false }, live);
    assert(!out);
}

/// A record whose lease has run out admits nobody.
pub fn a_lapsed_record_admits_nobody(admit: AdmitAs, certificate: Certificate, recorded: Recorded) {
    let out = admits(admit, certificate, recorded, false);
    assert(!out);
}

/// One certificate and record admit their process as one thing at most.
pub fn a_peer_is_admitted_as_one_thing(one: AdmitAs, other: AdmitAs, certificate: Certificate, recorded: Recorded, live: bool)
    requires one != other,
{
    let first = admits(one, certificate, recorded, live);
    let second = admits(other, certificate, recorded, live);
    assert(!(first && second));
}

/// An entry of the roster admits nobody once its lease ended by either clock, whichever says so first.
pub fn a_held_entry_ends_with_its_lease(certificate: Certificate, recorded: Recorded, expires_at: i64, now: i64, within_read: bool)
    requires now >= expires_at || !within_read,
{
    let runs = lease_runs(expires_at, now, within_read);
    let out = admits(AdmitAs::Control, certificate, recorded, runs);
    assert(!out);
}

}
