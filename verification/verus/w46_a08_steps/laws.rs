//! A domain and its ordered fields identify one receipt owner before hashing.

use crate::receipt_namespace_w46_step::{Domain, Owner, has_domain, has_fields};
use vstd::prelude::*;

verus! {

proof fn only_named_omits_the_second_field<T>(owner: Owner<T>, tag: Domain, first: T, second: Option<T>)
    requires
        has_domain(owner, tag),
        has_fields(owner, first, second),
    ensures
        (second is None) <==> (tag is Named),
{
}

proof fn same_domain_and_fields_identify_one_owner<T>(
    left: Owner<T>, right: Owner<T>, tag: Domain, first: T, second: Option<T>,
)
    requires
        has_domain(left, tag),
        has_domain(right, tag),
        has_fields(left, first, second),
        has_fields(right, first, second),
    ensures
        left == right,
{
    match tag {
        Domain::Local => {},
        Domain::Db => {},
        Domain::Oidc => {},
        Domain::Named => {},
    }
}

}
