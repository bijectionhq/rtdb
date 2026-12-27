//! A read of one database, cut out of a wider capability by the last delegate that holds it.
use std::collections::BTreeSet;

use rtdb_crypto::{KeyDigest, Signer, signed::Signed};
use {rtdb_domain::{birth::feed_key, scope::ScopeGrant}, rtdb_value::{error::Result, timestamp::Timestamp}};

use super::{Chain, Coverage, LabelCoverage, Leaf, MAX_LEAF_MICROS, Prefix, invalid_capability, narrowing};
use crate::{access::Access, rights::{Right, RightSet}};

/// How far the clock of a pool may be behind that of the signer. A leaf that lives longer than the pool's clock permits is
/// refused, so none is signed for the last seconds of the permitted life.
const CLOCK_MARGIN_MICROS: i64 = 30_000_000;

/// What a narrowed token permits: nothing but reads of one database, over the labels it names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadGrant {
    pub database: [u8; 16],
    /// The birth key of the database, or empty where its birth named none. A capability for this one database states its own.
    pub birth_key: Vec<u8>,
    /// The labels whose rows are visible beside those that carry none. RTDB compares them as bytes and gives them no meaning.
    pub scopes: BTreeSet<Vec<u8>>,
    /// The digest of the key that the caller of the token proves to the cell.
    pub holder: KeyDigest,
    /// The token ends here, or earlier: with its parent, or at the longest life that a cell admits.
    pub deadline: Timestamp,
}

impl Prefix {
    /// Signs a token for `grant` with the key of the last delegate. It is refused if the capability permits less than the grant.
    /// The roots of the cell are not consulted, so a capability that was revoked still gives a token, which the cell refuses.
    pub fn narrow_to_read(self, signer: &dyn Signer, grant: ReadGrant, now: Timestamp) -> Result<Chain> {
        let parent = self.unverified_delegations()?.pop().ok_or_else(invalid_capability)?;
        let ReadGrant { database, birth_key, scopes, holder, deadline } = grant;
        let named = &self.coordinates;
        let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
        if !narrowing::read_access_allowed(named.assigned(), parent.access.map(Access::bits), Access::READ.bits()) {
            return Err(invalid_capability());
        }
        let access = parent.access.map(|_| Access::READ);
        if !narrowing::read_parent(
            parent.cell == named.cell, parent.root == named.root, parent.root_version, named.root_version,
            parent.delegate == *signer.public_key(), parent.rights.contains(Right::Read), parent.rights.contains(Right::ReadProtected),
        ) {
            return Err(invalid_capability());
        }
        let birth_key = match &parent.coverage {
            Coverage::Database { birth_key, .. } => birth_key.clone(),
            Coverage::Cell | Coverage::KeyRanges { .. } => feed_key(&birth_key, &database).to_vec(),
        };
        let coverage = Coverage::Database {
            id: database, birth_key, labels: LabelCoverage::Only(ScopeGrant { read: scopes, write: BTreeSet::new() }),
        };
        let longest = now.0.saturating_add(MAX_LEAF_MICROS - CLOCK_MARGIN_MICROS);
        let expires_at = Timestamp(narrowing::read_expiry(deadline.0, parent.expires_at.0, longest));
        if !narrowing::read_target(
            database != [0; 16], coverage.valid(), parent.coverage.contains(&coverage), now.0, expires_at.0,
        ) {
            return Err(invalid_capability());
        }
        let leaf = Leaf {
            cell: parent.cell.clone(), root: parent.root.clone(), root_version: parent.root_version,
            parent_digest: Chain::link_digest(&parent), subject_key: holder, pool_ceiling: parent.pool_ceiling.clone(),
            coverage, rights, expires_at, access,
        };
        self.finish(Signed::sign(&leaf, signer)?)
    }
}
