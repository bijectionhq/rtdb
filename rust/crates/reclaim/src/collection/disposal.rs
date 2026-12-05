use std::future::Future;

use rtdb_store::directory::log_ended::{EndKind, LogEnded};
use rtdb_value::error::Result;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Disposal {
    Undisposed,
    Disposing,
    Absent,
}

pub trait DisposalEffects: Sync {
    fn resolve_predicates(&self, ended: LogEnded) -> impl Future<Output = Result<()>> + Send;
    fn parent(&self, database: Uuid) -> impl Future<Output = Result<Option<Uuid>>> + Send;
    fn record_retirement(&self, database: Uuid) -> impl Future<Output = Result<()>> + Send;
    fn mark_disposed(&self, database: Uuid, parent: Option<Uuid>) -> impl Future<Output = Result<()>> + Send;
    fn collect(&self, database: Uuid) -> impl Future<Output = Result<()>> + Send;
}

pub struct AuthorizedDisposal {
    ended: LogEnded,
    work: Work,
}

enum Work {
    RecordAndCollect,
    ResumeCollection,
}

pub fn authorize_disposal(ended: LogEnded, disposal: Disposal) -> Option<AuthorizedDisposal> {
    let work = match disposal {
        Disposal::Absent => match ended.kind() {
            EndKind::Dropped => return None,
            EndKind::Unborn | EndKind::UnsealedFork => Work::RecordAndCollect,
        },
        Disposal::Undisposed => Work::RecordAndCollect,
        Disposal::Disposing => Work::ResumeCollection,
    };
    Some(AuthorizedDisposal { ended, work })
}

pub async fn dispose(authorized: AuthorizedDisposal, effects: &impl DisposalEffects) -> Result<()> {
    let database = authorized.ended.db();
    if let Work::RecordAndCollect = authorized.work {
        effects.resolve_predicates(authorized.ended).await?;
        let parent = effects.parent(database).await?;
        effects.record_retirement(database).await?;
        effects.mark_disposed(database, parent).await?;
    }
    effects.collect(database).await
}
