//! Provider selection and field recognition compose to admit exactly the declared secret positions.

use crate::accounts_w44_step::account;
use vstd::prelude::*;

verus! {

proof fn only_the_providers_own_secret_is_visited(root: bool, oidc: bool, password: bool, client: bool)
    requires !(root && oidc),
    ensures
        (match selected(root, oidc) {
            Some(field) => allowed(field, password, client),
            None => false,
        }) <==> ((root && password) || (oidc && client)),
{
}

proof fn changing_provider_excludes_the_previous_secret(root: bool, password: bool, client: bool)
    requires !(password && client),
    ensures
        match (selected(root, !root), selected(!root, root)) {
            (Some(first), Some(second)) =>
                allowed(first, password, client) ==> !allowed(second, password, client),
            (None, _) | (Some(_), None) => false,
        },
{
}

proof fn a_non_digit_anywhere_excludes_an_account(bytes: Seq<u8>, at: int)
    requires 0 <= at < bytes.len(), bytes[at] < 48 || bytes[at] > 57,
    ensures !account(bytes),
{
}

}
