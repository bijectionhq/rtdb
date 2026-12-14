//! Register-family metadata for grants and guards narrower than a grant class.

use rtdb_cell::records::{ControlFamily, PoolDomainRecord};
use rtdb_identity::accounts::CELL_ACCOUNTS;
use rtdb_store::register::RegisterFamily;

use super::{Condition, HeadCensus, Reach, RegisterNamespace, RegisterSelection, Resource, Statement, register_resource};

struct RegisterAccess {
    family: RegisterFamily,
    reach: Reach,
    selection: RegisterSelection,
}

impl RegisterAccess {
    fn resource(&self) -> Resource {
        register_resource(RegisterNamespace::Family(self.family), self.reach, self.selection)
    }
}

const POOL_BINDING: RegisterAccess = RegisterAccess {
    family: ControlFamily::PoolDomain.declaration(),
    reach: Reach::EveryPool,
    selection: RegisterSelection::Child(PoolDomainRecord::KEY_SUFFIX),
};

const ACCOUNT: RegisterAccess = cell_family(CELL_ACCOUNTS);
const REVOCATION: RegisterAccess = cell_family(ControlFamily::TerminalPrincipalRevocation.declaration());
const ENROLLMENT: RegisterAccess = cell_family(ControlFamily::FenceEnrollment.declaration());

const fn cell_family(family: RegisterFamily) -> RegisterAccess {
    RegisterAccess { family, reach: Reach::Scope, selection: RegisterSelection::Descendants }
}

pub(super) fn control() -> Vec<Statement> {
    [
        ("ReadPoolDomain", &["s3:GetObject"][..], POOL_BINDING.resource(), None),
        ("BindPoolDomain", &["s3:PutObject"][..], POOL_BINDING.resource(), Some(Condition::CreateOnly)),
        ("ControlFenceLineage", &["s3:GetObject", "s3:PutObject", "s3:DeleteObject"][..],
            cell_family(ControlFamily::FenceLineage.declaration()).resource(), None),
        ("ControlFenceInstallationRead", &["s3:GetObject"][..],
            cell_family(ControlFamily::FenceInstallation.declaration()).resource(), None),
        ("ControlFenceRecoveryHeads", &["s3:GetObject"][..], Resource::AllHeadObjects, None),
        ("ControlTerminalHeadAnnex", &["s3:GetObject"][..], Resource::AllHeadAnnexes, None),
        ("ControlFenceRecoveryList", &["s3:ListBucket"][..], Resource::Bucket, Some(Condition::Prefixes(vec![
            Resource::Root(HeadCensus::PREFIX),
            RegisterAccess { selection: RegisterSelection::Exact, ..ENROLLMENT }.resource(),
            ENROLLMENT.resource(),
        ]))),
        ("ControlTerminalPrincipalRevocationList", &["s3:ListBucket"][..], Resource::Bucket,
            Some(Condition::Prefixes(vec![REVOCATION.resource()]))),
    ].into_iter().map(|(sid, actions, resource, condition)| {
        Statement::allow(sid.into(), actions.to_vec(), vec![resource], condition)
    }).collect()
}

pub(super) fn break_glass() -> Vec<Statement> {
    vec![Statement::allow(
        "BreakGlassDomainRebind".into(), vec!["s3:DeleteObject"], vec![POOL_BINDING.resource()], None,
    )]
}

pub(super) fn issuer() -> Vec<Statement> {
    [
        (&ACCOUNT, "ReadMemberAccount", "FindMemberAccount"),
        (&POOL_BINDING, "ReadIssuerPoolDomain", "FindIssuerPoolDomain"),
    ].into_iter().flat_map(|(access, read, list)| [
        Statement::allow(read.into(), vec!["s3:GetObject"], vec![access.resource()], None),
        Statement::allow(list.into(), vec!["s3:ListBucket"], vec![Resource::Bucket],
            Some(Condition::Prefixes(vec![access.resource()]))),
    ]).collect()
}

pub(super) fn pool_domain() -> Resource {
    POOL_BINDING.resource()
}

pub(super) fn cell_accounts() -> Resource {
    ACCOUNT.resource()
}
