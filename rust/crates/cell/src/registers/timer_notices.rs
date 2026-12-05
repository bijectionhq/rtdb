use std::{collections::BTreeMap, sync::OnceLock};

use parking_lot::Mutex;
use rtdb_store::directory::Pool;
use tokio::sync::{Notify, broadcast, mpsc};

use super::due::{DueShard, DueWork};

type Notice = (DueWork, bool);

#[derive(Default)]
pub(crate) struct TimerNotices {
    subscribers: Mutex<BTreeMap<(Pool, DueShard), broadcast::Sender<Notice>>>,
    outbound: OnceLock<mpsc::Sender<Notice>>,
    topology: Notify,
}

impl TimerNotices {
    pub(crate) fn outbound(&self) -> Option<mpsc::Receiver<Notice>> {
        let (sender, receiver) = mpsc::channel(1024);
        self.outbound.set(sender).ok().map(|()| receiver)
    }

    pub(crate) fn topology(&self) -> &Notify { &self.topology }

    pub(crate) fn subscribe(&self, pool: &Pool, shard: &DueShard) -> broadcast::Receiver<Notice> {
        let mut subscribers = self.subscribers.lock();
        subscribers.entry((pool.clone(), shard.clone())).or_insert_with(|| broadcast::channel(256).0).subscribe()
    }

    pub(crate) fn unsubscribe(&self, pool: &Pool, shard: &DueShard) {
        self.subscribers.lock().remove(&(pool.clone(), shard.clone()));
    }

    pub(super) fn emit(&self, work: DueWork, armed: bool) {
        if let Some(outbound) = self.outbound.get() {
            let _ = outbound.try_send((work.clone(), armed));
        }
        self.deliver(work, armed);
    }

    pub(crate) fn deliver(&self, work: DueWork, armed: bool) -> bool {
        let subscribers = self.subscribers.lock();
        if let Some(sender) = subscribers.get(&(work.marker.pool.clone(), work.shard().clone())) {
            return sender.send((work, armed)).is_ok();
        }
        false
    }
}
