//! The expiry probe is a subset of the root reads made at birth.
use crate::birth_maintenance_w47_step::{BirthHead, probes_expiry, reads_root};
use vstd::prelude::*;

verus! {

proof fn expiry_requires_a_root_read(head: BirthHead)
    requires probes_expiry(head),
    ensures reads_root(head), head is Sealed,
{
}

proof fn only_open_heads_read_without_expiry(head: BirthHead)
    ensures (reads_root(head) && !probes_expiry(head)) <==> (head is Open),
{
    match head {
        BirthHead::Open => {},
        BirthHead::Sealed => {},
        BirthHead::Ended => {},
    }
}

}
