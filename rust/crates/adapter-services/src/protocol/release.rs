//! Unary answers retain the closure check for each successful read.

use rtdb_database::delivery::cleared::{Cleared, NoErasable};

pub struct UnaryAnswer<T> {
    reply: T,
    checked: Option<Cleared<()>>,
}

impl<T> UnaryAnswer<T> {
    pub(crate) fn cleared(answer: Cleared<T>) -> Self {
        let (reply, closure) = answer.split();
        Self { reply, checked: Some(closure) }
    }

    pub(crate) fn refused(reply: T) -> Self {
        Self { reply, checked: None }
    }

    /// Render a port outcome without separating the successful reply from its closure check.
    pub(crate) fn from_read<R>(
        result: super::Outcome<Cleared<R>>, render: impl FnOnce(super::Outcome<R>) -> T,
    ) -> Self {
        match result {
            Ok(page) => {
                let (page, closure) = page.split();
                Self::cleared(closure.over(render(Ok(page))))
            }
            Err(reason) => Self::refused(render(Err(reason))),
        }
    }

    /// [`Self::from_read`] for a read no erase can reach.
    pub(crate) fn from_unerasable<R>(
        result: super::Outcome<R>, why: NoErasable, render: impl FnOnce(super::Outcome<R>) -> T,
    ) -> Self {
        Self::from_read(result.map(|page| Cleared::unerasable(page, why)), render)
    }

    pub(crate) fn map<U>(self, encode: impl FnOnce(T) -> U) -> UnaryAnswer<U> {
        UnaryAnswer { reply: encode(self.reply), checked: self.checked }
    }

    /// Keep every successful entry's check, even in a batch that also carries refusals.
    pub(crate) fn batch(entries: Vec<Self>) -> UnaryAnswer<Vec<T>> {
        let mut replies = Vec::with_capacity(entries.len());
        let checked = entries.into_iter().filter_map(|entry| {
            replies.push(entry.reply);
            entry.checked
        }).reduce(Cleared::and);
        UnaryAnswer { reply: replies, checked }
    }

    pub(crate) fn into_reply(self) -> T { self.reply }

    pub fn reply(&self) -> &T {
        &self.reply
    }

    #[cfg(test)]
    pub(crate) fn into_parts(self) -> (T, Option<Cleared<()>>) {
        (self.reply, self.checked)
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for UnaryAnswer<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnaryAnswer").field("reply", &self.reply).field("checked", &self.checked.is_some()).finish()
    }
}
