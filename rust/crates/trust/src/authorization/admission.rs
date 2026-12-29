//! Admission of a session's current observation for a particular operation.

use bijection_effects::WallTime;
use rtdb_value::error::Result;

use crate::{
    access::Access,
    acl::invalid_grant,
    authorization::{self, Authorized, DatabaseTarget, FootprintTarget, MemberPageTarget},
    rights::RightSet,
    session::DatabaseSession,
};

impl DatabaseSession {
    /// Admits export of a complete source birth under the same signed assignment as the inherited-history effects.
    pub fn authorize_copy_export(
        &self, pool: &str, id: [u8; 16], birth_key: &[u8], ceilings: &rtdb_domain::tenant::KeyGrants,
        actor: rtdb_domain::tenant::PrincipalIdentity, now: WallTime,
    ) -> Result<Authorized<authorization::CopyExportTarget>> {
        let current = self.observation(now)?;
        if !self.access().is_some_and(Access::admits_copy_export) {
            return Err(invalid_grant());
        }
        let needed = authorization::decision::copy_export_rights();
        authorization::authorize(current, pool, id, birth_key, ceilings, needed)?
            .bind_copy_actor(actor, self.subject_key())
    }

    /// Admits the exact database birth, with its explicit `ceilings`, in its current logical pool under the verified
    /// role.
    pub fn authorize_database(
        &self, pool: &str, id: [u8; 16], birth_key: &[u8], ceilings: &rtdb_domain::tenant::KeyGrants,
        needed: RightSet, now: WallTime,
    ) -> Result<Authorized<DatabaseTarget>> {
        authorization::authorize(self.observation(now)?, pool, id, birth_key, ceilings, needed)
    }

    /// Admits one whole footprint of the exact birth in its current logical pool.
    pub fn authorize_footprint(
        &self, pool: &str, id: [u8; 16], birth_key: &[u8], now: WallTime,
    ) -> Result<Authorized<FootprintTarget>> {
        authorization::authorize_footprint(self.observation(now)?, pool, id, birth_key)
    }

    /// Rechecks the entire selection of a directory answer at one current root observation.
    pub fn authorize_directory_page(
        &self, cell: &str, page: authorization::DirectoryRead<'_>, now: WallTime,
    ) -> Result<Authorized<authorization::DirectoryPageTarget>> {
        authorization::authorize_directory_page(self.observation(now)?, cell, page)
    }

    /// Admits one page of family `member`'s answer under this role, observed current at `now`, once its caller has
    /// admitted the member under it.
    pub fn authorize_member_page(&self, member: [u8; 16], now: WallTime) -> Result<Authorized<MemberPageTarget>> {
        authorization::authorize_member_page(self.observation(now)?, member, now)
    }
}
