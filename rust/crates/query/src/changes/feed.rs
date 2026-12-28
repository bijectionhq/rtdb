//! One page of a change feed: its window, its events, and its end where an erase can not be told.

use std::future::Future;

use rtdb_typed_model::changes::WhyEnded;
use rtdb_value::error::Result;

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

#[cfg(test)]
mod tests {
    use super::*;

    struct History(FeedSpan<Option<u64>, u64, WhyEnded>);

    impl TypedChangeStream for History {
        type Window = Option<u64>;
        type Page = u64;
        type Restored = u64;
        type Ended = WhyEnded;

        async fn window(&mut self) -> Result<FeedSpan<Self::Window, u64, WhyEnded>> { Ok(self.0) }

        async fn events(&mut self, window: Self::Window) -> Result<Option<u64>> {
            assert!(matches!(self.0, FeedSpan::Covered(_)));
            Ok(window)
        }

        async fn ended(&mut self, why: WhyEnded) -> Result<WhyEnded> {
            assert_eq!(self.0, FeedSpan::Covered(None));
            Ok(why)
        }
    }

    #[tokio::test]
    async fn restore_and_expiry_precede_event_reads_and_an_untellable_erase_ends_a_page() {
        use FeedSpan::{Covered, Expired, Restored};
        let unread = WhyEnded::Unread { readable: 17 };
        assert_eq!(page(History(Restored(5))).await.unwrap(), Restored(5));
        assert_eq!(page(History(Expired(unread))).await.unwrap(), Expired(unread));
        assert_eq!(page(History(Covered(Some(7)))).await.unwrap(), Covered(7));
        assert_eq!(page(History(Covered(None))).await.unwrap(), Expired(WhyEnded::Erased));
    }
}
