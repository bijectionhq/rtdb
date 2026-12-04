use std::{future::Future, sync::{Arc, Weak}};

use rtdb_types::applied_cut::Cut;
use rtdb_fold::meta::{FoldMeta};
use rtdb_types::store::read::{StorePage, StoreRead};
use rtdb_types::{Anomaly, AnomalyCategory, Result, rtdb_v1::{At, Basis}};

#[derive(Debug)]
pub struct FollowerStoreDelivery {
    basis: Basis,
    owner: Weak<()>,
}

impl FollowerStoreDelivery {
    pub fn new(basis: Basis, owner: &Arc<()>) -> Self { Self { basis, owner: Arc::downgrade(owner) } }

    pub fn basis(&self) -> Basis { self.basis }

    pub fn belongs_to(&self, owner: &Arc<()>) -> bool { self.owner.ptr_eq(&Arc::downgrade(owner)) }

    pub fn include(&mut self, other: Self) -> Result<()> {
        if !self.owner.ptr_eq(&other.owner) || self.basis.database_id() != other.basis.database_id() {
            return Err(Anomaly::new(AnomalyCategory::Interrupted, "rtdb/request-cancelled", "The request was cancelled"));
        }
        self.basis = self.basis.min(other.basis);
        Ok(())
    }

    pub fn include_in(admitted: &mut Option<Self>, read: Self) -> Result<()> {
        match admitted {
            Some(admitted) => admitted.include(read),
            None => {
                *admitted = Some(read);
                Ok(())
            },
        }
    }
}

pub struct MultiFollowerProgress {
    pub applied_position: u64,
    pub retained_from: Basis,
    pub writer_head: Basis,
    pub writer_head_position: u64,
}

impl MultiFollowerProgress {
    pub fn selected(cut: Cut, writer_head: Basis, writer_head_position: u64) -> Result<Self> {
        let applied_position = cut.basis.position();
        let retained_from = Basis::new(cut.basis.database_id(), 0);
        if writer_head.database_id() != cut.basis.database_id() || writer_head_position < applied_position {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/follower-progress-unavailable", "The writer head does not cover the selected follower cut"));
        }
        Ok(Self { applied_position, retained_from, writer_head, writer_head_position })
    }
}

/// A batch of follower Store reads shares the first page's exact cut.
pub async fn read_follower_store_batch<Page>(
    reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send),
    at: At, mut read_page: impl FnMut(StoreRead, At) -> Page,
) -> Result<(Vec<StorePage>, Option<FollowerStoreDelivery>)>
where
    Page: Future<Output = Result<(StorePage, FollowerStoreDelivery)>>,
{
    let mut page_at = at;
    let mut pages = Vec::with_capacity(reads.len());
    let mut delivery = None;
    for read in reads {
        let (page, received) = read_page(read, page_at).await?;
        FollowerStoreDelivery::include_in(&mut delivery, received)?;
        page_at = At::Exactly(page.cut.basis);
        pages.push(page);
    }
    Ok((pages, delivery))
}

pub fn require_plain_follower(meta: &FoldMeta) -> Result<()> {
    if meta.custody().has_groups() || meta.definitions().has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb/follower-plain", "The follower requires a plain Multi database"));
    }
    Ok(())
}
