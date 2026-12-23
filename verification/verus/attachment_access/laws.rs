use crate::access::AttachmentAccess;
use crate::carried::{Audience, CellName, TenantMember};
use crate::tenant_access::TenantAccess;
use vstd::prelude::*;

verus! {

// LAW: an attachment names the audience that its birth signed.
pub fn an_attachment_keeps_the_audience_of_its_birth(realm: CellName, birth: TenantAccess, signed: &TenantAccess)
    requires birth == *signed,
{
    let signed = signed.audience();
    let access = AttachmentAccess::from_birth(realm, birth);
    let served = access.audience();
    assert(served == signed);
}

// LAW: a hidden attachment admits nobody, and a caller that is no tenant is admitted to an open one alone.
pub fn a_hidden_attachment_admits_nobody(access: &AttachmentAccess, member: TenantMember<'_>) {
    let hidden = access.is_hidden();
    let anyone = access.admits(None);
    let tenant = access.admits(Some(member));
    assert(hidden ==> !anyone && !tenant);
    assert(anyone ==> *access is Open);
}

}
