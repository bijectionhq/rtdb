//! Unary answers that leave only under the release their read minted.

use rtdb_auth::AnswerRelease;

/// A unary reply as its handler answers it: an answer with the release its read minted after re-checking the caller's
/// authority, or a reply that carries no answer.
/// Only the data service takes the reply by value, and only by spending its release.
pub struct UnaryAnswer<T> {
    reply: T,
    release: Option<AnswerRelease>,
}

impl<T> UnaryAnswer<T> {
    pub(crate) fn released(reply: T, release: AnswerRelease) -> Self {
        Self { reply, release: Some(release) }
    }

    /// A reply that carries no answer: a refusal.
    pub(crate) fn refused(reply: T) -> Self {
        Self { reply, release: None }
    }

    pub(crate) fn map<U>(self, encode: impl FnOnce(T) -> U) -> UnaryAnswer<U> {
        UnaryAnswer { reply: encode(self.reply), release: self.release }
    }

    /// Keep every successful entry's window, even in a batch that also carries refusals.
    pub(crate) fn batch(entries: Vec<Self>) -> UnaryAnswer<Vec<T>> {
        let mut replies = Vec::with_capacity(entries.len());
        let release = entries.into_iter().filter_map(|entry| {
            replies.push(entry.reply);
            entry.release
        }).reduce(AnswerRelease::and);
        UnaryAnswer { reply: replies, release }
    }

    pub fn reply(&self) -> &T {
        &self.reply
    }

    pub(crate) fn into_parts(self) -> (T, Option<AnswerRelease>) {
        (self.reply, self.release)
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for UnaryAnswer<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnaryAnswer").field("reply", &self.reply).field("released", &self.release.is_some()).finish()
    }
}
