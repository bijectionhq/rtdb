//! Grant issuance and operator calls. Operator authentication comes from the connection.
use rtdb_adapter_api::{operator::v1 as proto, status::refused};
use rtdb_crypto::signed::Signed;
use rtdb_trust::capability::{Chain as Capability, Prefix, RootSigned};
use crate::{AdminClient, CellName, Chain, PoolKey, PoolName, RootId, answers::{invalid, malformed}, api::Anomaly};

pub use rtdb_crypto::{KeyDigest, PublicKey, SignatureAlgorithm, Signer, SigningKey};
pub use rtdb_trust::{
    access::{ASSIGNMENT_ROOT, Access},
    capability::{Coverage, Delegation, LabelCoverage, Leaf, NonemptyPools, PoolCeiling, RootCeiling, RootRef, RootRule, RootTransition, ThresholdRule},
    rotation::Rotation,
};

/// Sign a leaf directly under a single or threshold root.
pub fn issue(leaf: &Leaf, signers: &[&dyn Signer]) -> Result<Chain, Anomaly> {
    let signatures = signers.iter().map(|s| Signed::sign(leaf, *s)).collect::<Result<Vec<_>, _>>()?;
    let chain = Capability::single_leaf(leaf.cell.clone(), leaf.root.clone(), leaf.root_version, RootSigned::new(signatures)?)?;
    Chain::new(&chain.encode_base64url())
}

/// A signed delegation, before the final bearer has been named.
pub struct Delegated(Prefix);

impl Delegated {
    pub fn issue(first: &Delegation, signers: &[&dyn Signer]) -> Result<Self, Anomaly> {
        let signatures = signers.iter().map(|s| Signed::sign(first, *s)).collect::<Result<Vec<_>, _>>()?;
        Prefix::new(first.cell.clone(), first.root.clone(), first.root_version, RootSigned::new(signatures)?).map(Self)
    }

    pub fn digest(link: &Delegation) -> [u8; 32] { Capability::link_digest(link) }

    pub fn delegate(self, next: &Delegation, signer: &dyn Signer) -> Result<Self, Anomaly> {
        self.0.delegate(Signed::sign(next, signer)?).map(Self)
    }

    pub fn finish(self, leaf: &Leaf, signer: &dyn Signer) -> Result<Chain, Anomaly> {
        Chain::new(&self.0.finish(Signed::sign(leaf, signer)?)?.encode_base64url())
    }

    /// The parent accepted by [crate::narrow_read_token].
    pub fn to_bytes(&self) -> Vec<u8> { self.0.encode_cbor() }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Anomaly> { Prefix::decode_cbor(bytes).map(Self) }
}

pub fn sign_rotation(rotation: &mut Rotation, cell: &CellName, signer: &dyn Signer) -> Result<(), Anomaly> {
    let statement = rotation.statement(cell).ok_or_else(|| invalid("Invalid grant root rotation"))?;
    rotation.signatures.push(Signed::sign(&statement, signer)?.into_detached()?);
    Ok(())
}

pub struct GrantRoot {
    pub id: RootId,
    pub version: u64,
    pub rule: RootRule,
    pub ceiling: RootCeiling,
}

pub struct Published {
    pub version: u64,
    pub roots: Vec<GrantRoot>,
}

pub struct Rotated {
    pub set_version: u64,
    pub root_version: u64,
}

pub struct GrantRoots<'a>(&'a AdminClient);

impl AdminClient {
    pub fn grant_roots(&self) -> GrantRoots<'_> { GrantRoots(self) }
}

fn encode_ceiling(ceiling: &RootCeiling) -> Result<Vec<u8>, Anomaly> {
    serde_json::to_vec(ceiling).map_err(|_| invalid("Invalid grant root ceiling"))
}

fn encode_rule(rule: &RootRule) -> Result<Vec<u8>, Anomaly> {
    serde_json::to_vec(rule).map_err(|_| invalid("Invalid grant root rule"))
}

impl GrantRoots<'_> {
    pub async fn read(&self) -> Result<Published, Anomaly> {
        let mut client = self.0.connections.operator();
        let set = self.0.in_time(client.read_grant_roots(proto::ReadGrantRootsRequest {})).await?;
        let roots = set.roots.into_iter().map(|root| Ok(GrantRoot {
            id: RootId::try_from(root.root_id).map_err(|_| malformed())?,
            version: root.version,
            rule: serde_json::from_slice(&root.rule).map_err(|_| malformed())?,
            ceiling: serde_json::from_slice(&root.maximum_scope).map_err(|_| malformed())?,
        })).collect::<Result<_, Anomaly>>()?;
        Ok(Published { version: set.version, roots })
    }

    pub async fn pool_key(&self, cell: CellName, pool: PoolName) -> Result<PoolKey, Anomaly> {
        use proto::grant_roots_reply::Outcome;
        let mut client = self.0.connections.operator();
        let reply = self.0.in_time(client.grant_roots(proto::GrantRootsRequest { pool: pool.to_string() })).await?;
        match reply.outcome.ok_or_else(malformed)? {
            Outcome::Roots(set) => PoolKey::from_operator(cell, pool, &set),
            Outcome::Refusal(r) => Err(refused(&r)),
        }
    }

    /// Each order names the next version of the entire published set.
    pub async fn edit(&self, version: u64, change: RootTransition) -> Result<(), Anomaly> {
        let mut client = self.0.connections.operator();
        let edited = match change {
            RootTransition::Register { id, ceiling, rule } => self.0.in_time(client.register_grant_root(proto::RegisterGrantRootRequest {
                version, root_id: id.to_string(), maximum_scope: encode_ceiling(&ceiling)?, rule: encode_rule(&rule)?,
            })).await?,
            RootTransition::Widen { id, ceiling } => self.0.in_time(client.widen_grant_root(proto::WidenGrantRootRequest {
                version, root_id: id.to_string(), maximum_scope: encode_ceiling(&ceiling)?,
            })).await?,
            RootTransition::Remove { id } => self.0.in_time(client.remove_grant_root(proto::RemoveGrantRootRequest {
                version, root_id: id.to_string(),
            })).await?,
        };
        if edited.version != version { return Err(malformed()); }
        Ok(())
    }

    pub async fn rotate(&self, rotation: Rotation) -> Result<Rotated, Anomaly> {
        use proto::rotate_grant_root_reply::Outcome;
        let mut client = self.0.connections.operator();
        let reply = self.0.in_time(client.rotate_grant_root(proto::RotateGrantRootRequest {
            root_id: rotation.root_id.to_string(), from_version: rotation.from_version,
            next_rule: encode_rule(&rotation.rule)?, maximum_scope: encode_ceiling(&rotation.ceiling)?,
            signatures: rotation.signatures,
        })).await?;
        match reply.outcome.ok_or_else(malformed)? {
            Outcome::Rotated(v) => Ok(Rotated { set_version: v.set_version, root_version: v.root_version }),
            Outcome::Refusal(r) => Err(refused(&r)),
        }
    }
}

#[test]
fn a_threshold_leaf_requires_distinct_signers() {
    let signer = SigningKey::from_ed25519_seed(&[1; 32]);
    let leaf = Leaf {
        cell: CellName::try_from("cell".to_owned()).unwrap(),
        root: RootRef::Operator(RootId::try_from("issuer".to_owned()).unwrap()),
        root_version: 1, parent_digest: [0; 32], subject_key: signer.key_digest(),
        pool_ceiling: PoolCeiling::CellWide, coverage: Coverage::Cell,
        rights: crate::RightSet::only(crate::Right::Read), expires_at: crate::api::Timestamp(100), access: None,
    };
    assert!(issue(&leaf, &[]).is_err());
    assert!(issue(&leaf, &[&signer, &signer]).is_err());
    assert!(issue(&leaf, &[&signer]).is_ok());
}
