use kernel_logkeeper::stream::kwire::{Refusal, Reply, Request, TransportError};

use super::{JournalError, Result, Stamp};

pub use kernel_history::KeeperId;
pub use kernel_logkeeper::stream::kwire::Transport as KeeperTransport;

/// Request one keeper's interval for a fresh challenge using a client principal.
/// Authenticate the collected replies against the stream's verified roster with `verify_stamps`.
pub async fn stamp(
    transport: &dyn KeeperTransport,
    keeper: KeeperId,
    challenge: [u8; 32],
) -> Result<Stamp> {
    match transport.call(keeper, Request::Stamp { challenge }).await {
        Ok(Reply::Stamp(stamp)) if stamp.keeper == keeper && stamp.challenge == challenge => {
            Ok(stamp)
        }
        Ok(Reply::Refused(Refusal::Unauthorized)) => Err(JournalError::Unauthorized),
        Ok(Reply::Refused(Refusal::Busy | Refusal::NotFound))
        | Err(TransportError::Unreachable | TransportError::TimedOut) => {
            Err(JournalError::Unavailable)
        }
        Ok(_) | Err(TransportError::Protocol(_)) => Err(JournalError::Corrupted),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kernel_contract::next::BoxFuture;
    use kernel_history::{
        JournalId, Signer,
        attest::RosterEntry,
        kernel::{Member, Params, QUIET_MIN_MS},
    };

    use crate::next::{JournalClient, JournalTrustAnchor};

    use super::*;

    const KEEPER: KeeperId = KeeperId(1);
    const CHALLENGE: [u8; 32] = [4; 32];

    struct Endpoint(std::result::Result<Reply, TransportError>);

    impl KeeperTransport for Endpoint {
        fn identity_id(&self) -> [u8; 32] {
            [3; 32]
        }

        fn call(
            &self,
            keeper: KeeperId,
            request: Request,
        ) -> BoxFuture<'_, std::result::Result<Reply, TransportError>> {
            assert_eq!(keeper, KEEPER);
            assert_eq!(
                request,
                Request::Stamp {
                    challenge: CHALLENGE
                }
            );
            Box::pin(async { self.0.clone() })
        }
    }

    #[tokio::test]
    async fn stamp_binds_keeper_and_challenge_and_preserves_a_refusal() {
        let signer = Signer::from_seed(&[1; 32]);
        let valid = Stamp::sign(&signer, CHALLENGE, KEEPER, 11, 12);
        let other_keeper = Stamp::sign(&signer, CHALLENGE, KeeperId(2), 11, 12);
        let other_challenge = Stamp::sign(&signer, [5; 32], KEEPER, 11, 12);
        for (reply, expected) in [
            (Reply::Stamp(valid), Ok(valid)),
            (Reply::Stamp(other_keeper), Err(JournalError::Corrupted)),
            (Reply::Stamp(other_challenge), Err(JournalError::Corrupted)),
            (
                Reply::Refused(Refusal::Unauthorized),
                Err(JournalError::Unauthorized),
            ),
        ] {
            assert_eq!(
                stamp(&Endpoint(Ok(reply)), KEEPER, CHALLENGE).await,
                expected
            );
        }
    }

    #[tokio::test]
    async fn configured_client_preserves_its_anchor_and_rejects_duplicate_routes() {
        let signer = Signer::from_seed(&[1; 32]);
        let roster = [1, 2, 3]
            .into_iter()
            .map(|slot| RosterEntry {
                member: Member {
                    keeper: KeeperId(slot.into()),
                    key: Signer::from_seed(&[slot; 32]).public_key(),
                },
                zone: format!("zone-{slot}"),
                attestation: None,
            })
            .collect();
        let params = Params {
            n: 3,
            quiet_ms: QUIET_MIN_MS,
            quota_bytes: 4096,
            max_record_bytes: 64,
            max_batch_bytes: 256,
        };
        let anchor = Arc::new(JournalTrustAnchor::new(JournalId(1), params, roster).unwrap());
        let signed = Stamp::sign(&signer, CHALLENGE, KEEPER, 11, 12);
        let endpoint = Arc::new(Endpoint(Ok(Reply::Stamp(signed))));
        let routes = vec![KeeperId(3), KEEPER, KeeperId(2)];
        let client =
            JournalClient::from_transport(endpoint.clone(), anchor.clone(), routes.clone())
                .unwrap();
        assert_eq!(client.anchor(), anchor.as_ref());
        assert_eq!(client.keeper_routes(), routes.as_slice());
        assert_eq!(client.stamp(KEEPER, CHALLENGE).await, Ok(signed));
        assert!(JournalClient::from_transport(endpoint, anchor, vec![KEEPER; 2]).is_err());
    }
}
