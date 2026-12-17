//! Register-family metadata for grants and guards narrower than a grant class.

use rtdb_cell_records::records::ControlFamily;
use rtdb_identity::issuer_records::{PoolDomainRecord, accounts::CELL_ACCOUNTS};
use rtdb_log::scoped_head::HeadCensus;
use rtdb_store::register::RegisterFamily;

use super::{Condition, Reach, RegisterNamespace, RegisterSelection, Resource, Statement, register_resource};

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
    family: PoolDomainRecord::FAMILY,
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

/// The issuer's point reads of Control's provisioned admission records. It holds no list grant: a denied read is a
/// definite storage denial, never confirmed absent by listing.
pub(super) fn issuer() -> Vec<Statement> {
    [
        (&ACCOUNT, "ReadMemberAccount"),
        (&POOL_BINDING, "ReadIssuerPoolDomain"),
    ].into_iter().map(|(access, read)| {
        Statement::allow(read.into(), vec!["s3:GetObject"], vec![access.resource()], None)
    }).collect()
}

pub(super) fn bucket_denials() -> Vec<Statement> {
    let mut statements: Vec<_> = [
        (&REVOCATION, "DenyForeignTerminalPrincipalRevocationWrites", Some("DenyTerminalPrincipalRevocationSwap"), Some("DenyTerminalPrincipalRevocationDelete")),
        (&ACCOUNT, "DenyForeignMemberAccountWrites", None, Some("DenyMemberAccountDelete")),
        (&POOL_BINDING, "DenyForeignPoolDomainWrites", Some("DenyPoolDomainSwap"), None),
    ].into_iter().flat_map(|(access, foreign, swap, delete)| {
        let foreign_actions = match delete {
            Some(_) => vec!["s3:PutObject"],
            None => vec!["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"],
        };
        [
            Some(Statement::deny(foreign, foreign_actions, vec![access.resource()], Condition::OutsideControl)),
            swap.map(|sid| Statement::deny(sid, vec!["s3:PutObject"], vec![access.resource()], Condition::CompareAndSwap)),
            delete.map(|sid| Statement::deny(sid, vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], vec![access.resource()], None)),
        ].into_iter().flatten()
    }).collect();
    let receipt_birth = cell_family(ControlFamily::PrincipalReceiptBirth.declaration());
    let receipt_birth_floor = cell_family(ControlFamily::PrincipalReceiptBirthFloor.declaration()).resource();
    let authority_cut = cell_family(ControlFamily::AuthorityCut.declaration()).resource();
    statements.splice(3..3, [
        Statement::deny("DenyForeignPrincipalReceiptBirthAccess",
            vec!["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"],
            vec![receipt_birth.resource()], Condition::OutsideControl),
        Statement::deny("DenyPrincipalReceiptBirthSwap", vec!["s3:PutObject"],
            vec![receipt_birth.resource()], Condition::CompareAndSwap),
        Statement::deny("DenyForeignPrincipalReceiptBirthFloorAccess",
            vec!["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"],
            vec![receipt_birth_floor.clone()], Condition::OutsideControl),
        Statement::deny("DenyPrincipalReceiptBirthFloorRemoval",
            vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], vec![receipt_birth_floor], None),
        Statement::deny("DenyForeignAuthorityCutAccess", vec!["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"],
            vec![authority_cut.clone()], Condition::OutsideControl),
        Statement::deny("DenyAuthorityCutRemoval", vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], vec![authority_cut], None),
    ]);
    statements
}
