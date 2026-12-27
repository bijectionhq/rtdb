//! Register-family metadata for grants and guards narrower than a grant class.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod register_access_step;

use rtdb_cell_records::records::ControlFamily;
use rtdb_identity::issuer_records::{MediaNames, PoolDomainRecord, accounts::CELL_ACCOUNTS};
use rtdb_log::scoped_head::HeadCensus;
use rtdb_store::register::{GrantClass, RegisterFamily};

use super::{Condition, Reach, RegisterNamespace, RegisterSelection, Resource, Statement, Store, register_resource};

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

/// The media of the cell's storage domain.
const DOMAIN_MEDIA: RegisterAccess = RegisterAccess {
    family: MediaNames::FAMILY,
    reach: Reach::Scope,
    selection: RegisterSelection::Child(MediaNames::KEY_SUFFIX),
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

/// Every pool's domain and the domain's media, which only the control role writes, once each.
fn bindings() -> Vec<Resource> { vec![POOL_BINDING.resource(), DOMAIN_MEDIA.resource()] }

/// A worker reads its pool's binding and the domain's media before it opens any medium. Its class grants give it neither.
pub(super) fn worker() -> Statement {
    let own = RegisterAccess { reach: Reach::OwnPool, ..POOL_BINDING };
    Statement::allow("WorkerReadPoolDomain".into(), vec!["s3:GetObject"], vec![own.resource(), DOMAIN_MEDIA.resource()], None)
}

pub(super) fn control() -> Vec<Statement> {
    [
        ("ReadPoolDomain", &["s3:GetObject"][..], bindings(), None),
        // The discovery of pools lists the scope of all pools at once, which no grant of a class within a pool covers.
        ("ControlPoolList", &["s3:ListBucket"][..], vec![Resource::Bucket(Store::Registers)],
            Some(Condition::Prefixes(vec![Resource::Root(Store::Registers, "registers/rtdb/pool/")]))),
        ("BindPoolDomain", &["s3:PutObject"][..], bindings(), Some(Condition::CreateOnly)),
        ("ControlFenceLineage", &["s3:GetObject", "s3:PutObject", "s3:DeleteObject"][..],
            vec![cell_family(ControlFamily::FenceLineage.declaration()).resource()], None),
        ("ControlFenceInstallationRead", &["s3:GetObject"][..],
            vec![cell_family(ControlFamily::FenceInstallation.declaration()).resource()], None),
        ("ControlFenceRecoveryHeads", &["s3:GetObject"][..], vec![Resource::AllHeadObjects], None),
        // The disposal of a database lists its evidence and deletes each object by the tag that it listed.
        ("ControlKeeperEvidence", &["s3:GetObject"][..], vec![Resource::AllKeeperEvidence], None),
        ("ControlKeeperEvidenceDelete", &["s3:DeleteObject"][..], vec![Resource::AllKeeperEvidence], Some(Condition::TaggedDelete)),
        ("ControlKeeperEvidenceList", &["s3:ListBucket"][..], vec![Resource::Bucket(Store::Registers)],
            Some(Condition::Prefixes(vec![Resource::AllKeeperEvidence]))),
        ("ControlHeadCensusList", &["s3:ListBucket"][..], vec![Resource::Bucket(Store::Log)],
            Some(Condition::Prefixes(vec![Resource::Root(Store::Log, HeadCensus::PREFIX)]))),
        ("ControlFenceRecoveryList", &["s3:ListBucket"][..], vec![Resource::Bucket(Store::Registers)], Some(Condition::Prefixes(vec![
            RegisterAccess { selection: RegisterSelection::Exact, ..ENROLLMENT }.resource(),
            ENROLLMENT.resource(),
        ]))),
        ("ControlTerminalPrincipalRevocationList", &["s3:ListBucket"][..], vec![Resource::Bucket(Store::Registers)],
            Some(Condition::Prefixes(vec![REVOCATION.resource()]))),
    ].into_iter().map(|(sid, actions, resources, condition)| {
        Statement::allow(sid.into(), actions.to_vec(), resources, condition)
    }).collect()
}

pub(super) fn break_glass() -> Vec<Statement> {
    vec![Statement::allow(
        "BreakGlassDomainRebind".into(), vec!["s3:DeleteObject"], bindings(), None,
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
    let mut initial = true;
    for ch in family.chars() {
        let (next, letter) = register_access_step::sid_step(initial, ch as u32);
        initial = next;
        match letter {
            Some(true) => stem.extend(ch.to_uppercase()),
            Some(false) => stem.push(ch),
            None => {}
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
    let discipline = family.write_discipline();
    let Some(denials) = register_access_step::denials(
        family.grant_class() == GrantClass::CellControlOnly, discipline.allows_replace(), discipline.allows_delete(),
    ) else { return Vec::new(); };
    let stem = family_sid_stem(family.family());
    let resource = cell_family(family).resource();
    let foreign_actions = if denials.foreign_deletes {
        vec!["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"]
    } else {
        vec!["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"]
    };
    let mut out = Vec::with_capacity(register_access_step::statement_count(denials.swap, denials.removal));
    out.push(Statement::deny(
        &format!("DenyForeign{stem}Access"),
        foreign_actions,
        vec![resource.clone()],
        Condition::OutsideControl,
    ));
    if denials.swap {
        out.push(Statement::deny(
            &format!("Deny{stem}Swap"),
            vec!["s3:PutObject"],
            vec![resource.clone()],
            Condition::CompareAndSwap,
        ));
    }
    if denials.removal {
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
        (vec![REVOCATION.resource()], "DenyForeignTerminalPrincipalRevocationWrites", Some("DenyTerminalPrincipalRevocationSwap"), Some("DenyTerminalPrincipalRevocationDelete")),
        (vec![ACCOUNT.resource()], "DenyForeignMemberAccountWrites", None, Some("DenyMemberAccountDelete")),
        (vec![WATERMARK.resource()], "DenyForeignReceiptWatermarkWrites", None, Some("DenyReceiptWatermarkRemoval")),
        (bindings(), "DenyForeignPoolDomainWrites", Some("DenyPoolDomainSwap"), None),
    ].into_iter().flat_map(|(resources, foreign, swap, delete)| {
        let foreign_actions = match delete {
            Some(_) => vec!["s3:PutObject"],
            None => vec!["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"],
        };
        [
            Some(Statement::deny(foreign, foreign_actions, resources.clone(), Condition::OutsideControl)),
            swap.map(|sid| Statement::deny(sid, vec!["s3:PutObject"], resources.clone(), Condition::CompareAndSwap)),
            delete.map(|sid| Statement::deny(sid, vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], resources.clone(), None)),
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
    // The digest in its name states what an evidence object holds, so none is ever replaced.
    statements.push(Statement::deny("DenyKeeperEvidenceSwap", vec!["s3:PutObject"], vec![Resource::AllKeeperEvidence], Condition::CompareAndSwap));
    statements
}
