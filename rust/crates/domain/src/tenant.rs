//! Tenant selectors carried in a database birth or first publication.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::names::CellName;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod layout;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod renaming;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tenant_step;

use layout::{Identity, put_identity};
use renaming::{Kind as SelectorKind, Names, Renaming, rename};
use tenant_step as step;
pub(crate) use tenant_step::{PROVENANCE_VERSION, position_stands, recordable};

use rtdb_value::{
    error::{Anomaly, Code, IncorrectKind, Kind, Result},
    framing::Framing,
    hashing::Hashing,
    ordered_hex::hex_bytes,
    uri::UriParts,
};

pub const INVALID_TENANT_SELECTOR: Code = Code::new(
    "rtdb.value/tenant-selector", Kind::Incorrect(IncorrectKind::Invalid),
);

/// The incarnation of a local account: the operator assigns a new one whenever a name is given to another person and
/// keeps it across password changes, so a reassigned name never owns anything its predecessor held.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AccountIncarnation(Uuid);

impl AccountIncarnation {
    /// The single root account's, which no configuration gives to anyone else.
    pub const ROOT: Self = Self(Uuid::nil());

    /// The incarnation a configuration assigns to a listed account; the nil identifier is reserved for the root account.
    pub fn new(id: [u8; 16]) -> Result<Self> {
        if step::is_nil(&id) {
            return Err(Anomaly::from_code(INVALID_TENANT_SELECTOR, "A configured local account incarnation must not be nil"));
        }
        Ok(Self::from_bytes(id))
    }

    /// The incarnation a selector names, the root account's included.
    pub const fn from_bytes(id: [u8; 16]) -> Self { Self(Uuid::from_bytes(id)) }

    pub const fn as_bytes(&self) -> &[u8; 16] { self.0.as_bytes() }
}

/// Durable identity selectors. The database's deployment cell is its local authentication realm. A local account is its
/// name and its incarnation: a selector without one does not decode, and no reader falls back to the name.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TenantSelector {
    Local { realm: CellName, subject: String, incarnation: AccountIncarnation },
    Oidc { issuer: String, subject: String },
    CapabilityKey { cell: CellName, #[serde(with = "key_hex")] key_digest: [u8; 32] },
}

/// A member asserted by a credential verifier or by an authenticated relay.
#[derive(Clone, Copy, Debug)]
pub enum TenantMember<'a> {
    Local { subject: &'a str, incarnation: AccountIncarnation },
    Oidc { issuer: &'a str, subject: &'a str },
    CapabilityKey { cell: &'a CellName, key_digest: [u8; 32] },
}

/// The domain under which an account's whole identity becomes its opaque key.
const ACCOUNT_KEY: &[u8] = b"rtdb.authz/account-key/v1\0";

/// Who acted, as a record or a relay tells it: a Cell and one digest. The holder of an assigned key is that key. An account is
/// the digest of its whole identity, its realm or issuer and its incarnation included, so a record tells no account system,
/// name or issuer, and a name given to another person is another actor. Whoever holds the identity finds its records by
/// deriving the same key ([`TenantSelector::actor_key`]). Nobody reads the identity back out of it.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ActorKey {
    pub cell: CellName,
    pub digest: [u8; 32],
}

impl ActorKey {
    pub fn identity(&self) -> Identity<'_> { Identity::Key { cell: self.cell.as_str().as_bytes(), digest: &self.digest } }

    /// The member that this key names. [`TenantSelectors::admits`] finds an account by it too.
    pub fn member(&self) -> TenantMember<'_> { TenantMember::CapabilityKey { cell: &self.cell, key_digest: self.digest } }
}

impl TenantSelector {
    /// The opaque key of this actor in `realm`. None for a selector that names nobody there.
    pub fn actor_key(&self, realm: &CellName) -> Option<ActorKey> {
        let digest = match self.member_in(realm)? {
            TenantMember::CapabilityKey { key_digest, .. } => key_digest,
            TenantMember::Local { .. } | TenantMember::Oidc { .. } => {
                let mut account = Framing::new(ACCOUNT_KEY);
                put_identity(&mut account, &self.identity());
                Hashing::new(account.into_bytes().as_slice()).finish()
            }
        };
        Some(ActorKey { cell: realm.clone(), digest })
    }

    /// This identity by the bytes of its names, for a hash.
    pub fn identity(&self) -> Identity<'_> {
        match self {
            Self::Local { realm, subject, incarnation } => Identity::Local {
                realm: realm.as_str().as_bytes(), subject: subject.as_bytes(), incarnation: incarnation.as_bytes(),
            },
            Self::Oidc { issuer, subject } => Identity::Oidc { issuer: issuer.as_bytes(), subject: subject.as_bytes() },
            Self::CapabilityKey { cell, key_digest } => Identity::Key { cell: cell.as_str().as_bytes(), digest: key_digest },
        }
    }

    pub fn from_member(realm: &CellName, member: TenantMember<'_>) -> Option<Self> {
        match member {
            TenantMember::Local { subject, incarnation } =>
                Some(Self::Local { realm: realm.clone(), subject: subject.to_owned(), incarnation }),
            TenantMember::Oidc { issuer, subject } => Some(Self::Oidc { issuer: issuer.to_owned(), subject: subject.to_owned() }),
            TenantMember::CapabilityKey { cell, key_digest } if cell == realm =>
                Some(Self::CapabilityKey { cell: cell.clone(), key_digest }),
            TenantMember::CapabilityKey { .. } => None,
        }
    }

    /// Validates a selector received over a trusted internal identity port for this realm.
    pub fn member_in(&self, realm: &CellName) -> Option<TenantMember<'_>> {
        step::admits_here(self.valid(), self.cell().map(|cell| cell == realm)).then(|| self.member())
    }

    /// The Cell whose accounts or keys this names. An OIDC subject names none.
    fn cell(&self) -> Option<&CellName> {
        match self {
            Self::Local { realm, .. } => Some(realm),
            Self::Oidc { .. } => None,
            Self::CapabilityKey { cell, .. } => Some(cell),
        }
    }

    fn member(&self) -> TenantMember<'_> {
        match self {
            Self::Local { subject, incarnation, .. } => TenantMember::Local { subject, incarnation: *incarnation },
            Self::Oidc { issuer, subject } => TenantMember::Oidc { issuer, subject },
            Self::CapabilityKey { cell, key_digest } => TenantMember::CapabilityKey { cell, key_digest: *key_digest },
        }
    }

    /// What this names, and which of the two Cells it names it by.
    fn naming(&self, from: &CellName, to: &CellName) -> (SelectorKind, Names) {
        let (kind, named) = match self {
            Self::Local { realm, .. } => (SelectorKind::Account, Some(realm)),
            Self::Oidc { .. } => (SelectorKind::Issued, None),
            Self::CapabilityKey { cell, .. } => (SelectorKind::Key, Some(cell)),
        };
        let names = match named {
            Some(cell) if cell == from => Names::Lost,
            Some(cell) if cell == to => Names::Replacement,
            _ => Names::Other,
        };
        (kind, names)
    }

    /// This identity with a capability key named by the Cell `to`.
    fn moved(&self, to: &CellName) -> Self {
        match self {
            Self::CapabilityKey { key_digest, .. } => Self::CapabilityKey { cell: to.clone(), key_digest: *key_digest },
            Self::Local { .. } | Self::Oidc { .. } => self.clone(),
        }
    }

    /// The same stable identity named by the Cell `to` that rebuilt Cell `from`'s history ([`renaming::rename`]).
    /// A capability key is one stable assigned key whichever Cell names it, so it moves with the history.
    /// A local account belongs to its Cell's own accounts, which a rebuilt Cell never inherits, so it keeps its realm
    /// and admits no one there; an OIDC subject names no Cell. A selector that already names `to` admitted no one at
    /// `from` and has no renaming.
    fn rebased(&self, from: &CellName, to: &CellName) -> Option<Self> {
        let (kind, names) = self.naming(from, to);
        match rename(kind, names) {
            Renaming::Drops => None,
            Renaming::Stays => Some(self.clone()),
            Renaming::Moves => Some(self.moved(to)),
        }
    }

    pub(crate) fn valid(&self) -> bool {
        match self {
            Self::Local { subject, .. } => names_subject(subject),
            Self::Oidc { issuer, subject } => names_issuer(issuer) && names_subject(subject),
            Self::CapabilityKey { .. } => true,
        }
    }
}

fn names_subject(subject: &str) -> bool { step::subject_stands(subject.trim().is_empty(), subject.contains('\0')) }

fn names_issuer(issuer: &str) -> bool {
    UriParts::parse(issuer).is_ok_and(|uri| step::issuer_stands(
        matches!(uri.scheme(), Some("https" | "http")), uri.host().is_some(),
        uri.user_info().is_some(), uri.query().is_some(), uri.fragment().is_some(),
    ))
}

/// A nonempty, validated, canonical restricted audience.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BTreeSet<TenantSelector>", into = "BTreeSet<TenantSelector>")]
pub struct TenantSelectors(BTreeSet<TenantSelector>);

impl TryFrom<BTreeSet<TenantSelector>> for TenantSelectors {
    type Error = Anomaly;

    fn try_from(selectors: BTreeSet<TenantSelector>) -> Result<Self> {
        let valid = selectors.iter().filter(|selector| selector.valid()).count();
        if !step::audience_stands(selectors.len(), valid) {
            return Err(Anomaly::from_code(INVALID_TENANT_SELECTOR, "A restricted tenant audience requires valid identity selectors"));
        }
        Ok(Self(selectors))
    }
}

impl From<TenantSelectors> for BTreeSet<TenantSelector> {
    fn from(selectors: TenantSelectors) -> Self {
        selectors.0
    }
}

impl TenantSelectors {
    pub fn provision(creator: TenantSelector, additional: Option<Self>) -> Result<Self> {
        let mut selectors = additional.map_or_else(BTreeSet::new, |audience| audience.0);
        selectors.insert(creator);
        Self::try_from(selectors)
    }

    pub fn for_local(realm: CellName, subject: &str, incarnation: AccountIncarnation, additional: Option<Self>) -> Result<Self> {
        Self::provision(TenantSelector::Local { realm, subject: subject.to_owned(), incarnation }, additional)
    }

    /// Decode an optional field whose omission is meaningful and whose present value must be an audience.
    pub fn deserialize_present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Option<Self>, D::Error> {
        Self::deserialize(deserializer).map(Some)
    }

    /// Whether the audience names `member`. A key also stands for the account that it is the opaque key of: a pool member
    /// that reads for an account is told no more of it. No holder proves a key that is an account's digest.
    pub fn admits(&self, realm: &CellName, member: TenantMember<'_>) -> bool {
        let Some(selector) = TenantSelector::from_member(realm, member) else { return false };
        self.0.contains(&selector) || match selector {
            TenantSelector::CapabilityKey { key_digest, .. } =>
                self.0.iter().filter_map(|named| named.actor_key(realm)).any(|key| key.digest == key_digest),
            TenantSelector::Local { .. } | TenantSelector::Oidc { .. } => false,
        }
    }

    pub fn contains_audience(&self, audience: &Self) -> bool {
        audience.0.is_subset(&self.0)
    }

    /// The audience as the Cell `to` that rebuilt Cell `from`'s history names it. It admits at `to` exactly the assigned
    /// keys and OIDC subjects this audience admits at `from`. `None` is an audience that admitted no one at `from`.
    pub fn rebased(&self, from: &CellName, to: &CellName) -> Option<Self> {
        let moved: BTreeSet<_> = self.0.iter().filter_map(|selector| selector.rebased(from, to)).collect();
        (!moved.is_empty()).then_some(Self(moved))
    }

    pub fn selectors(&self) -> impl ExactSizeIterator<Item = &TenantSelector> {
        self.0.iter()
    }
}

/// The rights a database birth extends beyond the assignment root's ceiling, spelled as the list of `erase` and
/// `export`. Neither is ever implied by an aggregate: no other spelling, and no `all`, is accepted.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "Vec<String>", into = "Vec<String>")]
pub struct ExtendedRights {
    pub erase: bool,
    pub export: bool,
}

impl TryFrom<Vec<String>> for ExtendedRights {
    type Error = Anomaly;

    fn try_from(spellings: Vec<String>) -> Result<Self> {
        let mut held = Self::NONE.pair();
        for spelling in spellings {
            held = right_named(&spelling).and_then(|right| step::take_right(held, right)).ok_or_else(invalid_ceilings)?;
        }
        Ok(Self::of(held))
    }
}

fn right_named(spelling: &str) -> Option<step::Right> {
    match spelling {
        "erase" => Some(step::Right::Erase),
        "export" => Some(step::Right::Export),
        _ => None,
    }
}

impl From<ExtendedRights> for Vec<String> {
    fn from(rights: ExtendedRights) -> Self {
        [(rights.erase, "erase"), (rights.export, "export")].into_iter()
            .filter_map(|(held, spelling)| held.then(|| spelling.to_owned())).collect()
    }
}

impl ExtendedRights {
    pub const NONE: Self = Self { erase: false, export: false };

    pub const fn is_empty(self) -> bool { step::no_right(self.pair()) }

    const fn pair(self) -> (bool, bool) { (self.erase, self.export) }

    const fn of((erase, export): (bool, bool)) -> Self { Self { erase, export } }
}

/// One exact stable assigned key of a restricted audience and the rights the birth extends to it.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExplicitCeiling {
    pub identity: TenantSelector,
    pub rights: ExtendedRights,
}

/// A birth's explicit Erase and Export ceiling extensions: an immutable birth fact beside its restricted audience.
/// Each entry names a distinct capability key that is also in the audience and at least one right; local and OIDC
/// accounts take Erase and Export from their configured grants instead.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Vec<ExplicitCeiling>", into = "Vec<ExplicitCeiling>")]
pub struct ExplicitCeilings(Vec<ExplicitCeiling>);

impl TryFrom<Vec<ExplicitCeiling>> for ExplicitCeilings {
    type Error = Anomaly;

    fn try_from(mut entries: Vec<ExplicitCeiling>) -> Result<Self> {
        entries.sort();
        let distinct = entries.iter().zip(entries.iter().skip(1)).all(|(entry, next)| entry.identity != next.identity);
        let stand = entries.iter().all(|entry| step::ceiling_stands(
            matches!(entry.identity, TenantSelector::CapabilityKey { .. }), entry.rights.pair(),
        ));
        if !distinct || !stand {
            return Err(invalid_ceilings());
        }
        Ok(Self(entries))
    }
}

impl From<ExplicitCeilings> for Vec<ExplicitCeiling> {
    fn from(ceilings: ExplicitCeilings) -> Self { ceilings.0 }
}

impl ExplicitCeilings {
    pub const NONE: Self = Self(Vec::new());

    /// The extensions a birth with restricted `audience` declares, each naming an audience member.
    pub fn declared(entries: Vec<ExplicitCeiling>, audience: &TenantSelectors) -> Result<Self> {
        let ceilings = Self::try_from(entries)?;
        ceilings.require_within(audience)?;
        Ok(ceilings)
    }

    /// Refuses an extension naming an identity outside the restricted `audience`.
    pub fn require_within(&self, audience: &TenantSelectors) -> Result<()> {
        if self.0.iter().any(|entry| !audience.0.contains(&entry.identity)) {
            return Err(invalid_ceilings());
        }
        Ok(())
    }

    /// Whether every extension of `declared` is also one of these: an inherited birth never widens its source's.
    pub fn covers(&self, declared: &Self) -> bool {
        declared.0.iter().all(|entry| self.0.iter().any(|kept| kept.identity == entry.identity
            && step::covers_rights(kept.rights.pair(), entry.rights.pair())))
    }

    /// The extensions kept by a narrower or equal audience: inherited history keeps only its members' entries.
    pub fn within(&self, audience: &TenantSelectors) -> Self {
        Self(self.0.iter().filter(|entry| audience.0.contains(&entry.identity)).cloned().collect())
    }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn entries(&self) -> &[ExplicitCeiling] { &self.0 }

    /// The same extensions as the Cell `to` that rebuilt Cell `from`'s history names them: each stable assigned key
    /// keeps exactly its rights, and an extension of a selector the audience drops goes with it.
    pub fn rebased(&self, from: &CellName, to: &CellName) -> Result<Self> {
        Self::try_from(self.0.iter().filter_map(|entry| Some(ExplicitCeiling {
            identity: entry.identity.rebased(from, to)?, rights: entry.rights,
        })).collect::<Vec<_>>())
    }

    /// The rights this birth extends to the stable assigned key `key_digest` of `realm`.
    pub fn rights_of(&self, realm: &CellName, key_digest: [u8; 32]) -> ExtendedRights {
        let identity = TenantSelector::CapabilityKey { cell: realm.clone(), key_digest };
        let entry = self.0.iter().find(|entry| entry.identity == identity);
        ExtendedRights::of(step::extended(entry.map(|entry| entry.rights.pair())))
    }
}

fn invalid_ceilings() -> Anomaly {
    Anomaly::from_code(INVALID_TENANT_SELECTOR,
        "An explicit ceiling names a distinct capability key of the restricted audience and at least one right")
}

mod key_hex {
    use serde::{Deserialize, Deserializer, Serializer};

    use super::{hex_bytes, tenant_step as step};

    pub fn serialize<S: Serializer>(key: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex_bytes(key))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<[u8; 32], D::Error> {
        let encoded = String::deserialize(deserializer)?;
        let invalid = || serde::de::Error::custom("A capability tenant key requires 64 lowercase hexadecimal characters");
        let digits = encoded.as_bytes();
        if !step::spells_key(digits) {
            return Err(invalid());
        }
        let mut key = [0; 32];
        for (byte, pair) in key.iter_mut().zip(digits.chunks_exact(2)) {
            let [high, low] = pair else { return Err(invalid()) };
            *byte = step::hex_byte(*high, *low).ok_or_else(invalid)?;
        }
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cell(name: &str) -> CellName {
        CellName::try_from(name.to_owned()).unwrap()
    }

    #[test]
    fn a_rebuilt_cell_keeps_every_stable_key_ceiling_and_its_erase_grant() {
        let (source, replacement) = (cell("source"), cell("replacement"));
        let conductor = TenantSelector::CapabilityKey { cell: source.clone(), key_digest: [7; 32] };
        let incarnation = AccountIncarnation::from_bytes([1; 16]);
        let local = TenantSelector::Local { realm: source.clone(), subject: "operator".to_owned(), incarnation };
        let audience = TenantSelectors::try_from(BTreeSet::from([conductor.clone(), local.clone()])).unwrap();
        let ceilings = ExplicitCeilings::declared(
            vec![ExplicitCeiling { identity: conductor, rights: ExtendedRights { erase: true, export: false } }], &audience,
        ).unwrap();

        let moved_audience = audience.rebased(&source, &replacement).unwrap();
        let moved = ceilings.rebased(&source, &replacement).unwrap();

        moved.require_within(&moved_audience).unwrap();
        assert_eq!(moved.entries().len(), ceilings.entries().len());
        assert_eq!(moved.rights_of(&replacement, [7; 32]), ceilings.rights_of(&source, [7; 32]));
        assert!(moved.rights_of(&replacement, [7; 32]).erase);
        assert!(!moved.rights_of(&replacement, [7; 32]).export);
        assert!(moved_audience.admits(&replacement, TenantMember::CapabilityKey { cell: &replacement, key_digest: [7; 32] }));
        assert!(!moved_audience.admits(&replacement, TenantMember::Local { subject: "operator", incarnation }),
            "a rebuilt cell admits no account of the same name, even at the same incarnation");
        assert!(moved_audience.selectors().any(|selector| selector == &local));
    }

    #[test]
    fn a_rebuilt_cell_admits_no_selector_that_the_lost_cell_refused() {
        let (source, replacement) = (cell("source"), cell("replacement"));
        let key = |cell: &CellName, byte| TenantSelector::CapabilityKey { cell: cell.clone(), key_digest: [byte; 32] };
        let stranger = TenantMember::CapabilityKey { cell: &replacement, key_digest: [8; 32] };
        let incarnation = AccountIncarnation::from_bytes([1; 16]);
        let account = TenantSelector::Local { realm: replacement.clone(), subject: "operator".to_owned(), incarnation };
        let audience = TenantSelectors::try_from(BTreeSet::from([
            key(&source, 7), key(&replacement, 7), key(&replacement, 8), account.clone(),
        ])).unwrap();
        let ceilings = ExplicitCeilings::declared(
            vec![ExplicitCeiling { identity: key(&replacement, 7), rights: ExtendedRights { erase: true, export: true } }], &audience,
        ).unwrap();
        assert!(!audience.admits(&source, stranger));
        assert_eq!(ceilings.rights_of(&source, [7; 32]), ExtendedRights::NONE);

        let moved = audience.rebased(&source, &replacement).unwrap();
        let rights = ceilings.rebased(&source, &replacement).unwrap();

        assert_eq!(BTreeSet::from(moved.clone()), BTreeSet::from([key(&replacement, 7)]));
        assert!(!moved.admits(&replacement, stranger));
        assert!(!moved.admits(&replacement, TenantMember::Local { subject: "operator", incarnation }));
        assert!(rights.is_empty(), "the moved key takes no right the lost Cell did not give it");
        let refused = TenantSelectors::try_from(BTreeSet::from([account])).unwrap();
        assert!(refused.rebased(&source, &replacement).is_none(), "an audience that admitted no one stays closed");
        assert_eq!(audience.rebased(&source, &source), Some(audience));
    }

    /// N-L2: an audience names the person, not the name.
    #[test]
    fn a_reassigned_local_name_leaves_its_predecessors_audience() {
        let realm = cell("home");
        let [first, second] = [1, 2].map(|byte| AccountIncarnation::from_bytes([byte; 16]));
        let audience = TenantSelectors::for_local(realm.clone(), "alice", first, None).unwrap();
        assert!(audience.admits(&realm, TenantMember::Local { subject: "alice", incarnation: first }));
        assert!(!audience.admits(&realm, TenantMember::Local { subject: "alice", incarnation: second }));
        assert!(!audience.admits(&realm, TenantMember::Local { subject: "alice", incarnation: AccountIncarnation::ROOT }));
        assert!(!audience.contains_audience(&TenantSelectors::for_local(realm, "alice", second, None).unwrap()));
    }

    #[test]
    fn an_opaque_key_stands_for_one_exact_account_in_its_own_cell() {
        let (home, other) = (cell("home"), cell("other"));
        let local = |realm: &CellName, subject: &str, byte| TenantSelector::Local {
            realm: realm.clone(), subject: subject.into(), incarnation: AccountIncarnation::from_bytes([byte; 16]),
        };
        let oidc = |issuer: &str| TenantSelector::Oidc { issuer: issuer.into(), subject: "alice".into() };
        let holder = TenantSelector::CapabilityKey { cell: home.clone(), key_digest: [7; 32] };
        let alice = local(&home, "alice", 1);
        let others = [
            local(&home, "alice", 2), local(&home, "bob", 1), oidc("https://issuer.example"), oidc("https://issuer.example/"), holder.clone(),
        ];

        assert_eq!(holder.actor_key(&home).unwrap(), ActorKey { cell: home.clone(), digest: [7; 32] }, "a holder is its key");
        assert_eq!(alice.actor_key(&other), None);
        assert_eq!(local(&home, " ", 1).actor_key(&home), None);
        let key = alice.actor_key(&home).unwrap();
        let distinct: BTreeSet<_> = others.iter().chain([&alice]).map(|actor| actor.actor_key(&home).unwrap()).collect();
        assert_eq!(distinct.len(), others.len() + 1);

        let audience = TenantSelectors::provision(alice, None).unwrap();
        assert!(audience.admits(&home, key.member()));
        let elsewhere = ActorKey { cell: other.clone(), digest: key.digest };
        assert!(!audience.admits(&home, elsewhere.member()) && !audience.admits(&other, elsewhere.member()));
        for actor in others {
            assert!(!audience.admits(&home, actor.actor_key(&home).unwrap().member()));
        }
    }

    #[test]
    fn a_local_selector_round_trips_its_incarnation_and_one_without_it_is_refused() {
        let wire = r#"{"kind":"local","realm":"home","subject":"alice","incarnation":"01010101-0101-0101-0101-010101010101"}"#;
        let selector: TenantSelector = serde_json::from_str(wire).unwrap();
        assert_eq!(selector, TenantSelector::Local {
            realm: cell("home"), subject: "alice".into(), incarnation: AccountIncarnation::from_bytes([1; 16]),
        });
        assert_eq!(serde_json::to_string(&selector).unwrap(), wire);
        assert!(serde_json::from_str::<TenantSelector>(r#"{"kind":"local","realm":"home","subject":"alice"}"#).is_err());
        assert!(AccountIncarnation::new([0; 16]).is_err(), "a configuration never assigns the root incarnation");
    }
}
