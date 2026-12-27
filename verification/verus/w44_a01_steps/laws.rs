//! Provider selection and field recognition compose to admit exactly the declared secret positions.

use crate::accounts_w44_step::account;
use crate::secret_step::{is_authn, secret_field};
use vstd::prelude::*;

verus! {

fn only_the_providers_own_secret_is_visited(section: &str, tag: &str, field: &str) {
    let authn = is_authn(section);
    let allowed = secret_field(tag, field);
    assert(authn && allowed <==> section@ == "authn"@ && (
        (tag@ == "!SingleRootUser"@ && field@ == "password"@)
        || (tag@ == "!OpenIdConnect"@ && field@ == "clientSecret"@)
    ));
}

fn changing_provider_excludes_the_previous_secret(field: &str) {
    let password = secret_field("!SingleRootUser", field);
    let client = secret_field("!OpenIdConnect", field);
    proof {
        reveal_strlit("!SingleRootUser");
        reveal_strlit("!OpenIdConnect");
        reveal_strlit("password");
        reveal_strlit("clientSecret");
        assert("!SingleRootUser"@[1] != "!OpenIdConnect"@[1]);
        assert("password"@.len() != "clientSecret"@.len());
    }
    assert(!(password && client));
}

proof fn a_non_digit_anywhere_excludes_an_account(bytes: Seq<u8>, at: int)
    requires 0 <= at < bytes.len(), bytes[at] < 48 || bytes[at] > 57,
    ensures !account(bytes),
{
}

}
