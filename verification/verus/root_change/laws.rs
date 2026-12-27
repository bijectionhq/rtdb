use vstd::prelude::*;

use crate::root_change::{activation, may_sign_next};

verus! {

/// While a signer is installed, the key that ends it is another key at a later version. The version that stands is no change.
fn the_key_that_follows_is_another(installed: u64, asked: u64, well_formed: bool, same_key: bool) {
    let taken = may_sign_next(Some(installed), asked, well_formed, same_key);
    assert(taken ==> asked > installed && !same_key && well_formed);
    let again = activation(Some(installed), installed);
    assert(again is Installed);
}

} // verus!
