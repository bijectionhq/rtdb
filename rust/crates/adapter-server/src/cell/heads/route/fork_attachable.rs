//! Whether a reserved fork can still be attached.

use rtdb_auth::AnswerRelease;
use rtdb_cell::head_access::fork_attachable::ForkAttachable;
use rtdb_cell_records::records::fork_step::AttachTold;
use rtdb_trust::authorization::DirectoryRead;

use super::{BoundHeads, covers};
use crate::protocol::{Outcome as Reply, decode::cell::DecodedForkAttachable, lifecycle::refusal};
use crate::protocol::proto::{Empty, ForkAttachState, refusal::Reason};

impl BoundHeads {
    /// Where the fork stands for an attach. A capability hears it that reads the fork, or its parent before the fork has an
    /// audience. Only a state that can never change to "attachable" is final.
    pub(crate) async fn fork_attachable(&self, asked: DecodedForkAttachable) -> Reply<(ForkAttachState, AnswerRelease)> {
        let DecodedForkAttachable { database, birth_key } = asked;
        let access = &self.heads.access;
        let capability = self.principal.capability().ok_or(Reason::Unauthorized(Default::default()))?;
        if capability.cell().as_str() != access.cell() { return Err(Reason::Unauthorized(Default::default())); }
        let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let now = watch.wall.now();
        capability.check(now).map_err(|error| refusal(&error))?;
        let db = database.uuid();
        let answer = access.fork_attachable(db, self.principal.tenant_member(), covers(capability, db, now), &birth_key)
            .await.map_err(|error| refusal(&error))?;
        let (pool, birth_key, state) = match answer {
            ForkAttachable::Unknown => return Err(Reason::Unauthorized(Default::default())),
            ForkAttachable::NotReserved { pool, birth_key } => (pool, birth_key, ForkAttachState::NotReserved),
            ForkAttachable::Told { pool, birth_key, told } => (pool, birth_key, match told {
                AttachTold::Attachable => ForkAttachState::Attachable,
                AttachTold::Attaching => ForkAttachState::Attaching,
                AttachTold::Discarding => ForkAttachState::Discarding,
                AttachTold::Attached => ForkAttachState::Attached,
                AttachTold::Ended => ForkAttachState::Ended,
                AttachTold::Expired => ForkAttachState::Expired,
                AttachTold::Discarded => ForkAttachState::Discarded,
                AttachTold::Unknown => return Err(Reason::Unavailable(Empty {})),
            }),
        };
        let pool = rtdb_domain::names::PoolName::try_from(pool.as_str().to_owned())
            .map_err(|_| Reason::Unauthorized(Default::default()))?;
        let release = watch.release_directory(&self.heads, self.renewed().await?, DirectoryRead::Route { pool: &pool, id: database.0, birth_key: &birth_key })?;
        Ok((state, release))
    }
}
