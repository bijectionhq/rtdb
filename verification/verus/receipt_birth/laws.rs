use vstd::prelude::*;

use crate::birth_step::*;

verus! {

/// An account of another cell's realm gives no namespace, however alike the two names are.
fn a_foreign_account_has_no_birth(database: &[u8], key: &[u8], cell: &[u8], realm: &[u8], subject: &[u8])
    requires realm@ != cell@,
{
    let exact = is_exact(database, key, cell, Some(Holder::Local { realm, subject }));
    assert(!exact);
}

} // verus!
