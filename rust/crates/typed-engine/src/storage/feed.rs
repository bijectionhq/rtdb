//! One page of a change feed: its window, its events, and its end where an erase can not be told.

use std::{future::Future, pin::pin, task::{Context, Poll, Waker}};

use rtdb_typed_model::changes::WhyEnded;
use rtdb_value::error::{Anomaly, Result};

/// What follows a cursor. A restore gives the marker to resume after, and an expired feed says where to start again.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FeedSpan<T, R, E> {
    Covered(T),
    Restored(R),
    Expired(E),
}

impl<T, R, E> FeedSpan<T, R, E> {
    pub fn map<U>(self, project: impl FnOnce(T) -> U) -> FeedSpan<U, R, E> {
        match self {
            Self::Covered(value) => FeedSpan::Covered(project(value)),
            Self::Restored(marker) => FeedSpan::Restored(marker),
            Self::Expired(ended) => FeedSpan::Expired(ended),
        }
    }
}

/// The feed that one reader follows from one cursor, over the history that a store retains.
pub trait TypedChangeStream {
    /// The interval that a page may show, once the floor and the restores of the store admit the cursor.
    type Window;
    type Page;
    type Restored;
    type Ended;

    fn window(&mut self) -> impl Future<Output = Result<FeedSpan<Self::Window, Self::Restored, Self::Ended>>>;
    /// The events of the window with the evidence that they are all of it, bounded by the limits of the reader. None where the
    /// reader can hold a row that an erase of the window took and that no event of it can name to him
    /// ([`rtdb_typed_model::changes::erase_notice`]).
    fn events(&mut self, window: Self::Window) -> impl Future<Output = Result<Option<Self::Page>>>;
    fn ended(&mut self, why: WhyEnded) -> impl Future<Output = Result<Self::Ended>>;
}

/// What a page of the feed `S` says.
pub type Span<S> = FeedSpan<<S as TypedChangeStream>::Page, <S as TypedChangeStream>::Restored, <S as TypedChangeStream>::Ended>;

/// The window is judged before any row is read, and a feed that meets an erase that it can not tell ends as an expired one
/// does. So no store passes over such an erase.
pub async fn page<S: TypedChangeStream>(mut stream: S) -> Result<Span<S>> {
    let window = match stream.window().await? {
        FeedSpan::Covered(window) => window,
        FeedSpan::Restored(marker) => return Ok(FeedSpan::Restored(marker)),
        FeedSpan::Expired(ended) => return Ok(FeedSpan::Expired(ended)),
    };
    match stream.events(window).await? {
        Some(page) => Ok(FeedSpan::Covered(page)),
        None => Ok(FeedSpan::Expired(stream.ended(WhyEnded::Erased).await?)),
    }
}

/// Takes the page of a store that holds its history in memory. No step of such a store waits, so its page is there at once and
/// a caller that is not async can take it.
pub fn resident<T>(page: impl Future<Output = Result<T>>) -> Result<T> {
    match pin!(page).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(page) => page,
        Poll::Pending => Err(Anomaly::from_code(rtdb_value::errors::QUERY_EXECUTION_FAILED, "A feed over memory waited for its page")),
    }
}

#[test]
fn a_resident_feed_takes_a_ready_page_and_refuses_a_wait() {
    assert_eq!(resident(std::future::ready(Ok(7))).unwrap(), 7);
    let error = resident(std::future::pending::<Result<u8>>()).unwrap_err();
    assert_eq!(error.code, rtdb_value::errors::QUERY_EXECUTION_FAILED);
}
