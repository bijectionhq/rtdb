use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_tx::transact::AnswerHolds;
use rtdb_typed::recorded_answer::RecordedAnswer;
use rtdb_reclaim_ledger::held_answers::HeldAnswers;
use rtdb_value::error::Result;

/// Passive custody access shared by reads, guard admission and Changes.
#[derive(Clone)]
pub(super) struct AnswerCustody {
    pub(super) home: HeldAnswers,
}

impl AnswerCustody {
    pub(super) async fn hold(&self, handle: AnswerHandle, body: Vec<u8>) -> Result<AnswerHandle> {
        self.home.hold(handle, body).await?;
        Ok(handle)
    }
}

#[async_trait::async_trait]
impl AnswerHolds for AnswerCustody {
    async fn redeem(&self, handle: AnswerHandle) -> Result<bytes::Bytes> {
        let body = self.home.get(handle).await?;
        if !RecordedAnswer::is_recorded_body(&body) {
            return Err(AnswerReadToken::invalid());
        }
        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use uuid::Uuid;
    use rtdb_reclaim_ledger::{held_answers::HeldManifest, held_answers::HeldPart};

    use super::*;

    #[tokio::test]
    async fn a_followed_reader_refuses_a_placed_held_manifest() {
        let database = Uuid::from_u128(1);
        let owner = Uuid::from_u128(2);
        let custody = rtdb_unit_store::memory::units().ephemeral_custody();
        let extent = HeldManifest::frame_part(b"extent");
        let part = AnswerHandle::from_body(4, &extent);
        HeldAnswers::new(custody.clone(), owner).hold(part, extent).await.unwrap();
        let manifest = HeldManifest::new(4, BTreeMap::from([(1, HeldPart { database: owner, handle: part })])).unwrap();
        let handle = manifest.address();
        let home = HeldAnswers::new(custody, database);
        home.hold(handle, manifest.body()).await.unwrap();

        let custody = AnswerCustody { home };
        assert_eq!(custody.redeem(handle).await.unwrap_err().code, AnswerReadToken::invalid().code);
    }
}
