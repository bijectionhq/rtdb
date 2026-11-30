use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use rtdb_directory::{Directory, MemberId, MemberRecord};
use rtdb_types::Result;
use tokio::time::Instant;

const ROSTER_TTL: Duration = Duration::from_secs(1);

pub(crate) type Members = BTreeMap<MemberId, MemberRecord>;
type RosterRead = Shared<BoxFuture<'static, (Instant, Result<Arc<Members>>)>>;

#[derive(Default)]
pub(crate) struct MemberRoster(Mutex<Option<RosterRead>>);

impl MemberRoster {
    pub(crate) async fn read(&self, directory: &Arc<dyn Directory>) -> Result<Arc<Members>> {
        let read = {
            let mut cached = self.0.lock();
            if let Some(read) = cached.as_ref().filter(|read| {
                let active_read = read.strong_count().is_some_and(|owners| owners > 1);
                read.peek().map_or(active_read, |(as_of, _)| as_of.elapsed() < ROSTER_TTL)
            }) {
                read.clone()
            } else {
                let directory = Arc::clone(directory);
                let read = async move {
                    let members = directory.members().await.map(|records| {
                        Arc::new(records.into_iter().map(|member| (member.id.clone(), member)).collect())
                    });
                    (Instant::now(), members)
                }.boxed().shared();
                *cached = Some(read.clone());
                read
            }
        };
        read.await.1
    }
}
