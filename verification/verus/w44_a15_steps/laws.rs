//! Application and uncertainty about prior use are mutually exclusive.

use crate::submit_step::{EvidenceKind, applied, uncertain};
use vstd::prelude::*;

verus! {

proof fn applied_has_known_prior_use(kind: EvidenceKind)
    requires applied(kind),
    ensures !uncertain(kind),
{
}

proof fn neither_applied_nor_uncertain(kind: EvidenceKind)
    ensures
        (!applied(kind) && !uncertain(kind)) <==>
            (kind == EvidenceKind::Validated || kind == EvidenceKind::Refused || kind == EvidenceKind::OtherUnrecorded),
{
}

}
