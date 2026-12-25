//! What a reader of the names under the directory of a database learns.

use crate::root_name::{a_name_is_shaped, one_name, read, text_of, RootName};
use vstd::prelude::*;

verus! {

/// ROOT-NAME-1: the name of a root is read back as what it was written from. So the position, the catalog and the digest of a
/// root are known from its name, and no other root has the same name.
fn a_name_reads_back(name: &RootName, text: &[u8]) -> (out: Option<RootName>)
    requires text@ == text_of(*name),
    ensures out == Some(*name),
{
    let out = read(text);
    proof {
        a_name_is_shaped(*name);
        if out is Some { one_name(out->Some_0, *name); }
    }
    out
}

/// ROOT-NAME-2: only a birth root and its copies are read as a birth. A root that a writer cut is read as one, also at position
/// zero, and so is never taken for the state before every record.
fn a_cut_root_is_no_birth(name: &RootName, text: &[u8]) -> (out: bool)
    requires text@ == text_of(*name),
    ensures out == (*name is Birth || *name is BirthCopy),
{
    match a_name_reads_back(name, text) {
        Some(RootName::Birth) | Some(RootName::BirthCopy { .. }) => true,
        _ => false,
    }
}

}
