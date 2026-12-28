//! Fair-share pre-authentication login places and per-principal call/session shares across protocol listeners.

use std::{
    future::Future,
    net::{IpAddr, Ipv6Addr, SocketAddr},
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};

use rtdb_budget::shares::{Share, Shares};
use rtdb_value::error::{Anomaly, Overload};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{Authenticator, auth_step};

/// Whose share a login from `address` counts in: an IPv6 network of 64 bits is one source, since one host has all of it.
pub fn source_ip(address: IpAddr) -> IpAddr {
    match address.to_canonical() {
        IpAddr::V4(address) => address.into(),
        IpAddr::V6(address) => Ipv6Addr::from_bits(auth_step::source_network(address.to_bits())).into(),
    }
}

/// One pre-authentication login slot held for a source IPv4 address or IPv6 /64 prefix until dropped.
pub struct LoginPlace {
    _share: Share<Option<IpAddr>>,
    _permit: OwnedSemaphorePermit,
}

/// The places of callers that nobody knows yet, apart from the places of authenticated calls or sessions.
/// A login waits for a password hash, startup frame or issuer, and one that will fail waits as long as any other,
/// so it takes no place from a call or session whose caller is known.
pub struct LoginPlaces {
    places: Arc<Semaphore>,
    sources: Arc<Shares<Option<IpAddr>>>,
}

impl LoginPlaces {
    /// `total` logins at once, of which one source (IPv4 address or IPv6 /64 prefix) has at most three quarters.
    pub fn new(total: usize) -> Self {
        Self { places: Arc::new(Semaphore::new(total)), sources: Shares::of(total) }
    }

    /// Claims one login place for `remote`, released when the returned [`LoginPlace`] drops.
    pub fn try_acquire(&self, remote: Option<SocketAddr>) -> Option<LoginPlace> {
        let share = self.sources.take(remote.map(|remote| source_ip(remote.ip())))?;
        let permit = Arc::clone(&self.places).try_acquire_owned().ok()?;
        Some(LoginPlace { _share: share, _permit: permit })
    }

    /// Runs `login` for a connection from `remote` in one of the places. Without a free place, only a login that has
    /// nothing to wait for, such as one whose password was proved before, is answered.
    pub async fn run<T, E>(
        &self,
        remote: Option<SocketAddr>,
        login: impl Future<Output = std::result::Result<T, E>>,
        overloaded: impl FnOnce(Anomaly) -> E,
    ) -> std::result::Result<T, E> {
        match self.try_acquire(remote) {
            Some(_place) => login.await,
            None => {
                let mut login = pin!(login);
                let mut cx = Context::from_waker(Waker::noop());
                match login.as_mut().poll(&mut cx) {
                    Poll::Ready(done) => done,
                    Poll::Pending => Err(overloaded(Anomaly::overloaded(
                        Overload::Connections,
                        "The logins that can wait at once are in use",
                    ))),
                }
            }
        }
    }
}

/// The calls or sessions each actor has in flight, by its receipt namespace.
pub type ActorShares = Shares<[u8; 32]>;

/// One call's or session's place in its actor's share.
pub type ActorShare = Share<[u8; 32]>;

/// The shares of `total` places among the actors that can log in. One has every place where no other can: a single
/// account, and no trust roots by which a capability chain or bearer token could name somebody else.
pub fn actor_shares(total: usize, authenticator: &Authenticator, bearers: bool) -> Arc<ActorShares> {
    if auth_step::sole_actor(authenticator.has_one_account(), bearers) {
        ActorShares::of_one(total)
    } else {
        ActorShares::of(total)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_budget::memory::MemoryBudget;

    use super::*;
    use crate::{AccountIncarnation, AuthConfig, Grants, LocalAccount, Method, MethodRule, PasswordHash, Secret};

    fn from(address: &str) -> Option<SocketAddr> {
        Some(SocketAddr::new(address.parse().unwrap(), 9))
    }

    #[test]
    fn login_places_cap_each_ipv4_and_ipv6_64_source_and_release_on_drop() {
        let places = LoginPlaces::new(4);
        let mut held: Vec<_> = (0..3)
            .map(|last| places.try_acquire(from(&format!("2001:db8::{last}"))).unwrap())
            .collect();
        assert!(places.try_acquire(from("2001:db8::9")).is_none(), "same /64 is capped at 3/4");
        let other = places.try_acquire(from("192.0.2.1")).unwrap();
        assert!(places.try_acquire(from("192.0.2.2")).is_none(), "global total is exhausted");
        drop(other);
        assert!(places.try_acquire(from("2001:db8::9")).is_none(), "source cap still holds");
        let v6_other = places.try_acquire(from("2001:db9::1")).unwrap();
        drop(v6_other);
        held.pop();
        assert!(places.try_acquire(from("2001:db8::9")).is_some());
        drop(held);
    }

    #[tokio::test]
    async fn a_login_without_a_place_is_polled_once_and_dropped_unless_it_was_ready() {
        struct Dropped(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) { self.0.store(true, std::sync::atomic::Ordering::SeqCst); }
        }

        let places = LoginPlaces::new(1);
        let held = places.try_acquire(None).unwrap();
        let ready = places.run(None, std::future::ready(Ok::<_, Anomaly>(7)), |why| why).await;
        assert_eq!(ready.unwrap(), 7);

        let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let guard = Dropped(Arc::clone(&gone));
        let waits = async move {
            let _guard = guard;
            std::future::pending::<Result<(), Anomaly>>().await
        };
        assert!(places.run(None, waits, |why| why).await.is_err());
        assert!(gone.load(std::sync::atomic::Ordering::SeqCst), "nobody waits for a refused login");

        drop(held);
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let waiting = places.run(None, async { released.await.map_err(|_| "dropped") }, |_| "overloaded");
        let meanwhile = async {
            assert!(places.try_acquire(None).is_none(), "a login that waits keeps its place");
            release.send(()).unwrap();
        };
        let (answer, ()) = tokio::join!(biased; waiting, meanwhile);
        assert_eq!(answer, Ok(()));
        assert!(places.try_acquire(None).is_some());
    }

    #[tokio::test]
    async fn actor_shares_enforces_fair_share_across_principals_unless_only_one_account_exists() {
        let memory = MemoryBudget::new(1 << 20);
        let single = Authenticator::open(
            AuthConfig::SingleRootUser { password: Secret::new("secret") },
            Arc::clone(&memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();
        let take_all = |shares: &Arc<ActorShares>, key: [u8; 32]| {
            std::iter::from_fn(|| shares.take(key)).collect::<Vec<_>>().len()
        };
        assert_eq!(take_all(&actor_shares(4, &single, false), [1; 32]), 4);
        assert_eq!(take_all(&actor_shares(4, &single, true), [1; 32]), 3);

        let hash = PasswordHash::BCrypt("$2y$04$bZE2x3EFl5/PyaiWqtN86.5/DQFsDWoUnWAyEPpiT6oJDUpWxzhq.".into());
        let multi = Authenticator::open(
            AuthConfig::UserList {
                users: BTreeMap::from([
                    ("alice".into(), LocalAccount::new(hash.clone(), AccountIncarnation::new([1; 16]).unwrap())),
                    ("bob".into(), LocalAccount::new(hash, AccountIncarnation::new([2; 16]).unwrap())),
                ]),
                rules: vec![MethodRule::any(Method::Password)],
                grants: Grants::new(),
            },
            Arc::clone(&memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();
        let shares = actor_shares(4, &multi, false);
        let alice: Vec<_> = std::iter::from_fn(|| shares.take([1; 32])).collect();
        assert_eq!(alice.len(), 3, "alice leaves 1/4 for other principals");
        let bob = shares.take([2; 32]).unwrap();
        drop((alice, bob));
        assert_eq!(shares.holders(), 0);
    }
}
