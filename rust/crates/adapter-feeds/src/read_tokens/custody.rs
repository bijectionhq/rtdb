use rtdb_storage_encoding::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_tx::transact::AnswerHolds;
use rtdb_typed_model::query_witness::is_recorded_body;
use rtdb_reclaim_ledger::held_answers::HeldAnswers;
use rtdb_value::error::Result;

/// Passive custody access shared by reads, guard admission and Changes.
#[derive(Clone)]
pub(super) struct AnswerCustody {
    pub(super) home: HeldAnswers,
}

#[async_trait::async_trait]
impl AnswerHolds for AnswerCustody {
    async fn redeem(&self, handle: AnswerHandle) -> Result<bytes::Bytes> {
        let body = self.home.get(handle).await?;
        if !is_recorded_body(&body) {
            return Err(AnswerReadToken::invalid());
        }
        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    #[tokio::test]
    async fn a_followed_reader_refuses_a_placed_held_manifest() {
        let database = Uuid::from_u128(1);
        let home = HeldAnswers::new(
            rtdb_unit_store::memory::units().ephemeral_custody(), database, rtdb_keys::memory::object_name_key(),
        );
        let body = b"rtdb.held-set/manifest\x02".to_vec();
        let handle = AnswerHandle::from_body(4, &body);
        home.hold(&mut home.reserve(home.admit().await.unwrap(), [handle].into()).await.unwrap(), handle, body).await.unwrap();

        let custody = AnswerCustody { home };
        assert_eq!(custody.redeem(handle).await.unwrap_err().code, AnswerReadToken::invalid().code);
    }
}
