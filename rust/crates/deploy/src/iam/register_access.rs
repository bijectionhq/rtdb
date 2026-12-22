//! Register-family metadata for grants and guards narrower than a grant class.

use rtdb_cell_records::records::ControlFamily;
use rtdb_identity::issuer_records::{PoolDomainRecord, accounts::CELL_ACCOUNTS};
use rtdb_log::scoped_head::HeadCensus;
use rtdb_store::register::{GrantClass, RegisterFamily};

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

const WATERMARK: RegisterAccess = RegisterAccess {
    family: ControlFamily::ReceiptWatermark.declaration(),
    reach: Reach::EveryPool,
    selection: RegisterSelection::Descendants,
};

const ACCOUNT: RegisterAccess = cell_family(CELL_ACCOUNTS);
const REVOCATION: RegisterAccess = cell_family(ControlFamily::TerminalPrincipalRevocation.declaration());
const ENROLLMENT: RegisterAccess = cell_family(ControlFamily::FenceEnrollment.declaration());

const fn cell_family(family: RegisterFamily) -> RegisterAccess {
    RegisterAccess { family, reach: Reach::Scope, selection: RegisterSelection::Descendants }
}

/// A worker reads its pool's binding before it opens any medium. Its class grants give it nothing of the family.
pub(super) fn worker() -> Statement {
    let own = RegisterAccess { reach: Reach::OwnPool, ..POOL_BINDING };
    Statement::allow("WorkerReadPoolDomain".into(), vec!["s3:GetObject"], vec![own.resource()], None)
}

pub(super) fn control() -> Vec<Statement> {
    [
        ("ReadPoolDomain", &["s3:GetObject"][..], POOL_BINDING.resource(), None),
        // The discovery of pools lists the scope of all pools at once, which no grant of a class within a pool covers.
        ("ControlPoolList", &["s3:ListBucket"][..], Resource::Bucket, Some(Condition::Prefixes(vec![Resource::Root("registers/rtdb/pool/")]))),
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

/// PascalCase SID stem derived from a kebab-case register family name
/// (e.g., `"receipt-sweep"` -> `"ReceiptSweep"`, `"principal-receipt-birth-floor"` -> `"PrincipalReceiptBirthFloor"`).
pub(super) fn family_sid_stem(family: &str) -> String {
    let mut stem = String::with_capacity(family.len());
    for part in family.split('-') {
        let mut chars = part.chars();
        if let Some(first) = chars.next() {
            stem.extend(first.to_uppercase());
            stem.push_str(chars.as_str());
        }
    }
    stem
}

/// Derives explicit bucket-policy Control-only access, swap, and deletion denials directly from a
/// `GrantClass::CellControlOnly` [`RegisterFamily`] declaration and its [`WriteDiscipline`].
///
/// Every `CellControlOnly` register family—including `ReceiptSweep`, `PrincipalReceiptBirth`,
/// `PrincipalReceiptBirthFloor`, `AuthorityCut`, `RegionImport`, and any future `CellControlOnly`
/// progress register added to `ControlFamily::ALL`—automatically inherits matching bucket denials:
/// - `DenyForeign<Stem>Access` denies all non-Control reads/writes (and deletes when Control may delete);
/// - `Deny<Stem>Swap` denies conditional replacement whenever `!discipline.allows_replace()`;
/// - `Deny<Stem>Removal` denies object and version deletion unconditionally whenever `!discipline.allows_delete()`.
pub(super) fn cell_control_only_denials(family: RegisterFamily) -> Vec<Statement> {
    if family.grant_class() != GrantClass::CellControlOnly {
        return Vec::new();
    }
    let stem = family_sid_stem(family.family());
    let resource = cell_family(family).resource();
    let discipline = family.write_discipline();
    let foreign_actions = if discipline.allows_delete() {
        vec!["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"]
    } else {
        vec!["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"]
    };
    let mut out = vec![Statement::deny(
        &format!("DenyForeign{stem}Access"),
        foreign_actions,
        vec![resource.clone()],
        Condition::OutsideControl,
    )];
    if !discipline.allows_replace() {
        out.push(Statement::deny(
            &format!("Deny{stem}Swap"),
            vec!["s3:PutObject"],
            vec![resource.clone()],
            Condition::CompareAndSwap,
        ));
    }
    if !discipline.allows_delete() {
        out.push(Statement::deny(
            &format!("Deny{stem}Removal"),
            vec!["s3:DeleteObject", "s3:DeleteObjectVersion"],
            vec![resource],
            None,
        ));
    }
    out
}

pub(super) fn bucket_denials() -> Vec<Statement> {
    let mut statements: Vec<_> = [
        (&REVOCATION, "DenyForeignTerminalPrincipalRevocationWrites", Some("DenyTerminalPrincipalRevocationSwap"), Some("DenyTerminalPrincipalRevocationDelete")),
        (&ACCOUNT, "DenyForeignMemberAccountWrites", None, Some("DenyMemberAccountDelete")),
        (&WATERMARK, "DenyForeignReceiptWatermarkWrites", None, Some("DenyReceiptWatermarkRemoval")),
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
    let mut control_only = Vec::new();
    for family in ControlFamily::ALL {
        let declaration = family.declaration();
        if declaration.grant_class() != GrantClass::CellControlOnly {
            continue;
        }
        if matches!(family, ControlFamily::AuthorityCut) {
            let authority_cut = cell_family(ControlFamily::AuthorityCut.declaration()).resource();
            control_only.push(Statement::deny("DenyForeignAuthorityCutAccess", vec!["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"],
                vec![authority_cut.clone()], Condition::OutsideControl));
            control_only.push(Statement::deny("DenyAuthorityCutRemoval", vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], vec![authority_cut], None));
        } else {
            control_only.extend(cell_control_only_denials(declaration));
        }
    }
    statements.splice(3..3, control_only);
    statements
}
