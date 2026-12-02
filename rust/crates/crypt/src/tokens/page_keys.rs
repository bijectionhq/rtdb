use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use ring::{digest, hkdf};
use rtdb_types::{Result, Timestamp, rtdb_v1::{Basis, LabelScope}};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{Kms, DataKey, Generation, MAX_WRAPPED_KEY_BYTES, PAGE_BYTES, PageToken, Purpose, TAG_BYTES, TokenAuthority, TokenIssuer, TokenKey, invalid_metadata, siv, wrapping_context};

const PAGE_FORMAT: &[u8] = b"RTDBP\x01";
const PAGE_DERIVATION: &[u8] = b"rtdb.v1/portable-page-key/1";
const PAGE_WRAPPING: &[u8] = b"rtdb.v1/wrapped-page-key/1";
const HEADER_BYTES: usize = PAGE_FORMAT.len() + 16 + 16 + 8;
const CURSOR_BYTES: usize = PAGE_BYTES + 8;
pub const PORTABLE_PAGE_LIFETIME: Duration = Duration::from_secs(30 * 60);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageKeyId {
    pub history: Uuid,
    pub original: Generation,
}

impl PageKeyId {
    pub(super) fn is_portable_token(token: &[u8]) -> bool { token.starts_with(PAGE_FORMAT) }

    fn bytes(self) -> [u8; 40] {
        let mut bytes = [0; 40];
        bytes[..16].copy_from_slice(self.history.as_bytes());
        bytes[16..32].copy_from_slice(self.original.database.as_bytes());
        bytes[32..].copy_from_slice(&self.original.number.to_be_bytes());
        bytes
    }

    fn header(self) -> Vec<u8> {
        [PAGE_FORMAT, &self.bytes()].concat()
    }

    pub fn from_token(token: &[u8]) -> Result<Self> {
        let invalid = || Purpose::Page.invalid();
        if token.len() != HEADER_BYTES + CURSOR_BYTES + TAG_BYTES { return Err(invalid()); }
        let fields = token[..HEADER_BYTES].strip_prefix(PAGE_FORMAT).ok_or_else(invalid)?;
        let (history, fields) = fields.split_first_chunk::<16>().ok_or_else(invalid)?;
        let (database, fields) = fields.split_first_chunk::<16>().ok_or_else(invalid)?;
        let original = Generation { database: Uuid::from_bytes(*database), number: u64::from_be_bytes(fields.try_into().map_err(|_| invalid())?) };
        let history = Uuid::from_bytes(*history);
        if history.is_nil() || original.database.is_nil() { return Err(invalid()); }
        Ok(Self { history, original })
    }

    pub fn scope(self, labels: Option<&LabelScope>) -> [u8; 16] {
        let original = *self.original.database.as_bytes();
        labels.map_or(original, |labels| labels.main_read_incarnation(original))
    }
}

#[async_trait]
pub trait ImportedPageKeys: Send + Sync {
    async fn get(&self, key: PageKeyId) -> Result<Option<WrappedPageKey>>;
}

#[derive(Clone)]
pub(super) struct PortablePages {
    history: Uuid,
    lifetime_micros: i64,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    keys: Arc<dyn ImportedPageKeys>,
}

pub(super) struct PageIssuer {
    id: PageKeyId,
    expires_at: Timestamp,
    pub(super) resumed: bool,
}

impl TokenAuthority {
    pub fn portable_history(&self) -> Option<Uuid> { self.pages.as_ref().map(|pages| pages.history) }

    pub fn with_portable_pages(
        mut self, history: Uuid, lifetime: Duration, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, keys: Arc<dyn ImportedPageKeys>,
    ) -> Result<Self> {
        let lifetime_micros = i64::try_from(lifetime.as_micros()).map_err(|_| invalid_metadata())?;
        if history.is_nil() || lifetime_micros == 0 { return Err(invalid_metadata()); }
        self.pages = Some(PortablePages { history, lifetime_micros, clock, keys });
        Ok(self)
    }

    pub(super) fn page_issuer(&self, original: Generation) -> Result<Option<PageIssuer>> {
        let Some(pages) = &self.pages else { return Ok(None); };
        let now = (pages.clock)();
        let expires_at = Timestamp(now.0.checked_add(pages.lifetime_micros).ok_or_else(invalid_metadata)?);
        Ok(Some(PageIssuer { id: PageKeyId { history: pages.history, original }, expires_at, resumed: false }))
    }

    async fn read_page_key(&self, id: PageKeyId, pages: &PortablePages, now: Timestamp) -> Result<PageKey> {
        let invalid = || Purpose::Page.invalid();
        if id.history != pages.history { return Err(invalid()); }
        if id.original.database == self.incarnation {
            let key = self.keys.get(id.original.number).await?.filter(|key| key.generation() == id.original).ok_or_else(invalid)?;
            return key.page_key(self.kms.as_ref(), pages.history).await;
        }
        let key = pages.keys.get(id).await?.ok_or_else(invalid)?;
        key.open(self.kms.as_ref(), id, now).await
    }

    pub(super) async fn seal_portable_page(&self, mut page: PageToken, issuer: &PageIssuer, scope: Option<&LabelScope>) -> Result<Vec<u8>> {
        let pages = self.pages.as_ref().ok_or_else(invalid_metadata)?;
        let now = (pages.clock)();
        let key = self.read_page_key(issuer.id, pages, now).await?;
        page.basis = Basis::new(issuer.id.scope(scope), page.basis.position());
        key.seal(PageCursor { page, expires_at: issuer.expires_at }, scope, now)
    }

    pub(super) async fn resume_portable_page(&self, token: &[u8], scope: Option<&LabelScope>) -> Result<(PageToken, TokenIssuer)> {
        let pages = self.pages.as_ref().ok_or_else(|| Purpose::Page.invalid())?;
        let id = PageKeyId::from_token(token)?;
        let now = (pages.clock)();
        let key = self.read_page_key(id, pages, now).await?;
        let PageCursor { mut page, expires_at } = key.open(token, scope, now)?;
        let current = *self.incarnation.as_bytes();
        page.basis = Basis::new(scope.map_or(current, |labels| labels.main_read_incarnation(current)), page.basis.position());
        let mut issuer = self.issuer().await?;
        issuer.page = Some(PageIssuer { id, expires_at, resumed: true });
        Ok((page, issuer))
    }

    pub(super) async fn check_portable_page(&self, issuer: &PageIssuer) -> Result<()> {
        let pages = self.pages.as_ref().ok_or_else(invalid_metadata)?;
        let now = (pages.clock)();
        if now >= issuer.expires_at { return Err(Purpose::Page.invalid()); }
        let key = self.read_page_key(issuer.id, pages, now).await?;
        if key.unreadable_by.is_some_and(|deadline| now.0 >= deadline) { return Err(Purpose::Page.invalid()); }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PageCursor {
    pub page: PageToken,
    pub expires_at: Timestamp,
}

pub struct PageKey {
    id: PageKeyId,
    material: DataKey,
    retained_through: Option<u64>,
    unreadable_by: Option<i64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WrappedPageKey {
    id: PageKeyId,
    custody: Generation,
    retained_through: u64,
    unreadable_by: Option<i64>,
    commitment: [u8; 32],
    wrapped: Vec<u8>,
}

impl TokenKey {
    pub async fn page_key(&self, kms: &dyn Kms, history: Uuid) -> Result<PageKey> {
        let original = self.generation();
        if history.is_nil() || original.database.is_nil() { return Err(invalid_metadata()); }
        let id = PageKeyId { history, original };
        let unwrapped = kms.unwrap_with_retirement(original, &self.wrapped, &wrapping_context(original)).await?;
        let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, PAGE_DERIVATION);
        let mut material = DataKey::new([0; 32]);
        salt.extract(unwrapped.data_key.as_ref()).expand(&[&id.bytes()], PageKeyLength)
            .map_err(|_| invalid_metadata())?.fill(material.as_mut()).map_err(|_| invalid_metadata())?;
        Ok(PageKey { id, material, retained_through: None, unreadable_by: unwrapped.unreadable_by })
    }
}

struct PageKeyLength;
impl hkdf::KeyType for PageKeyLength { fn len(&self) -> usize { 32 } }

impl PageKey {
    pub fn id(&self) -> PageKeyId { self.id }

    pub fn expiring_by(mut self, deadline: Timestamp) -> Self {
        self.unreadable_by = Some(self.unreadable_by.map_or(deadline.0, |previous| previous.min(deadline.0)));
        self
    }

    fn validate(&self, cursor: PageCursor, labels: Option<&LabelScope>, now: Timestamp) -> Result<()> {
        if now >= cursor.expires_at || self.unreadable_by.is_some_and(|deadline| now.0 >= deadline)
            || cursor.page.basis.incarnation() != self.id.scope(labels)
            || self.retained_through.is_some_and(|through| cursor.page.basis.position() > through)
        {
            return Err(Purpose::Page.invalid());
        }
        Ok(())
    }

    pub fn seal(&self, cursor: PageCursor, labels: Option<&LabelScope>, now: Timestamp) -> Result<Vec<u8>> {
        self.validate(cursor, labels, now)?;
        let mut payload = Zeroizing::new(cursor.page.basis.to_bytes().to_vec());
        payload.extend_from_slice(&cursor.page.clock.0.to_be_bytes());
        payload.extend_from_slice(&cursor.page.offset.to_be_bytes());
        payload.extend_from_slice(&cursor.page.request);
        payload.extend_from_slice(&cursor.expires_at.0.to_be_bytes());
        let mut token = self.id.header();
        let ciphertext = siv(&self.material)?.encrypt([token.as_slice()], &payload).map_err(|_| Purpose::Page.invalid())?;
        token.extend_from_slice(&ciphertext);
        Ok(token)
    }

    pub fn open(&self, token: &[u8], labels: Option<&LabelScope>, now: Timestamp) -> Result<PageCursor> {
        let invalid = || Purpose::Page.invalid();
        if PageKeyId::from_token(token)? != self.id { return Err(invalid()); }
        let (header, encrypted) = token.split_at(HEADER_BYTES);
        let payload = Zeroizing::new(siv(&self.material)?.decrypt([header], encrypted).map_err(|_| invalid())?);
        let (basis, payload) = payload.split_first_chunk::<{Basis::WIDTH}>().ok_or_else(invalid)?;
        let (clock, payload) = payload.split_first_chunk::<8>().ok_or_else(invalid)?;
        let (offset, payload) = payload.split_first_chunk::<8>().ok_or_else(invalid)?;
        let (request, expires_at) = payload.split_first_chunk::<32>().ok_or_else(invalid)?;
        let cursor = PageCursor {
            page: PageToken {
                basis: Basis::from_bytes(basis).map_err(|_| invalid())?, clock: Timestamp(i64::from_be_bytes(*clock)),
                offset: u64::from_be_bytes(*offset), request: *request,
            },
            expires_at: Timestamp(i64::from_be_bytes(expires_at.try_into().map_err(|_| invalid())?)),
        };
        self.validate(cursor, labels, now)?;
        Ok(cursor)
    }

    pub async fn wrap(&self, destination: &dyn Kms, custody: Generation, verified_through: u64) -> Result<WrappedPageKey> {
        let retained_through = self.retained_through.map_or(verified_through, |prior| prior.min(verified_through));
        let commitment = material_commitment(&self.material);
        let mut wrapped = WrappedPageKey {
            id: self.id, custody, retained_through, unreadable_by: self.unreadable_by, commitment, wrapped: Vec::new(),
        };
        wrapped.wrapped = destination.wrap(custody, &self.material, &wrapped.context()).await?;
        if wrapped.wrapped.is_empty() || wrapped.wrapped.len() > MAX_WRAPPED_KEY_BYTES { return Err(invalid_metadata()); }
        Ok(wrapped)
    }
}

impl WrappedPageKey {
    pub const MAX_ENCODED_BYTES: usize = 4 * MAX_WRAPPED_KEY_BYTES + 1024;

    pub fn id(&self) -> PageKeyId { self.id }
    pub fn custody(&self) -> Generation { self.custody }
    pub fn retained_through(&self) -> u64 { self.retained_through }
    pub fn unreadable_by(&self) -> Option<i64> { self.unreadable_by }

    pub fn accepts_retry(&self, other: &Self) -> bool {
        self.id == other.id && self.custody == other.custody && self.retained_through == other.retained_through
            && self.unreadable_by.unwrap_or(i64::MAX) <= other.unreadable_by.unwrap_or(i64::MAX) && self.commitment == other.commitment
    }

    fn context(&self) -> Vec<u8> {
        let mut context = PAGE_WRAPPING.to_vec();
        context.extend_from_slice(&self.id.bytes());
        context.extend_from_slice(self.custody.database.as_bytes());
        context.extend_from_slice(&self.custody.number.to_be_bytes());
        context.extend_from_slice(&self.retained_through.to_be_bytes());
        context.push(u8::from(self.unreadable_by.is_some()));
        context.extend_from_slice(&self.unreadable_by.unwrap_or_default().to_be_bytes());
        context.extend_from_slice(&self.commitment);
        context
    }

    pub async fn open(&self, kms: &dyn Kms, id: PageKeyId, now: Timestamp) -> Result<PageKey> {
        if self.id != id || self.unreadable_by.is_some_and(|deadline| now.0 >= deadline) { return Err(Purpose::Page.invalid()); }
        let unwrapped = self.unwrap(kms).await?;
        let unreadable_by = self.unreadable_by.into_iter().chain(unwrapped.unreadable_by).min();
        Ok(PageKey { id, material: unwrapped.data_key, retained_through: Some(self.retained_through), unreadable_by })
    }

    pub async fn verify_wrapping(&self, kms: &dyn Kms) -> Result<()> { self.unwrap(kms).await.map(drop) }

    async fn unwrap(&self, kms: &dyn Kms) -> Result<crate::UnwrappedKey> {
        if self.wrapped.is_empty() || self.wrapped.len() > MAX_WRAPPED_KEY_BYTES { return Err(invalid_metadata()); }
        let unwrapped = kms.unwrap_with_retirement(self.custody, &self.wrapped, &self.context()).await?;
        if material_commitment(&unwrapped.data_key) != self.commitment { return Err(invalid_metadata()); }
        Ok(unwrapped)
    }
}

fn material_commitment(material: &DataKey) -> [u8; 32] {
    digest::digest(&digest::SHA256, material.as_ref()).as_ref().try_into().expect("SHA-256 is 32 bytes")
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

    use crate::{FileKms, LocalKms};

    use super::*;
    use super::super::TokenKeys;

    struct Current(TokenKey);

    #[async_trait]
    impl TokenKeys for Current {
        async fn current(&self) -> Result<TokenKey> { Ok(self.0.clone()) }
        async fn get(&self, number: u64) -> Result<Option<TokenKey>> { Ok((number == self.0.generation().number).then(|| self.0.clone())) }
    }

    struct Imported(Option<WrappedPageKey>);

    #[async_trait]
    impl ImportedPageKeys for Imported {
        async fn get(&self, key: PageKeyId) -> Result<Option<WrappedPageKey>> { Ok(self.0.as_ref().filter(|held| held.id() == key).cloned()) }
    }

    #[tokio::test]
    async fn a_portable_continuation_keeps_its_page_key_clock_and_expiry_on_a_successor() {
        let current = Arc::new(AtomicI64::new(10));
        let page_clock = {
            let current = current.clone();
            Arc::new(move || Timestamp(current.load(Ordering::Acquire)))
        };
        let new_kms = || {
            let current = current.clone();
            Arc::new(LocalKms::new(move || current.load(Ordering::Acquire)))
        };
        let original = Generation { database: Uuid::from_u128(1), number: 9 };
        let successor = Generation { database: Uuid::from_u128(2), number: 1 };
        let history = Uuid::from_u128(3);
        let origin = new_kms();
        let destination = new_kms();
        let origin_key = TokenKey::create(origin.as_ref(), original).await.unwrap();
        let successor_key = TokenKey::create(destination.as_ref(), successor).await.unwrap();
        let original_tokens = TokenAuthority::new(original.database, origin.clone(), Arc::new(Current(origin_key.clone())))
            .with_portable_pages(history, Duration::from_micros(20), page_clock.clone(), Arc::new(Imported(None))).unwrap();
        let key = origin_key.page_key(origin.as_ref(), history).await.unwrap();
        let imported = key.wrap(destination.as_ref(), successor, 9).await.unwrap();
        let destination_tokens = TokenAuthority::new(successor.database, destination.clone(), Arc::new(Current(successor_key.clone())))
            .with_portable_pages(history, Duration::from_micros(90), page_clock.clone(), Arc::new(Imported(Some(imported.clone())))).unwrap();
        let replaced = TokenAuthority::new(successor.database, destination, Arc::new(Current(successor_key)))
            .with_portable_pages(Uuid::from_u128(4), Duration::from_micros(90), page_clock, Arc::new(Imported(Some(imported)))).unwrap();
        let scope = LabelScope { read: [b"reader".to_vec()].into(), ..Default::default() };
        let original_basis = Basis::new(scope.main_read_incarnation(*original.database.as_bytes()), 7);
        let successor_basis = Basis::new(scope.main_read_incarnation(*successor.database.as_bytes()), 7);
        let page = PageToken { basis: original_basis, clock: Timestamp(8), offset: 2, request: [7; 32] };
        let first = original_tokens.issuer().await.unwrap().seal_page_in(&page, Some(&scope)).await.unwrap();
        assert!(replaced.resume_page_in(&first, Some(&scope)).await.is_err());
        current.store(20, Ordering::Release);
        let (resumed, issuer) = destination_tokens.resume_page_in(&first, Some(&scope)).await.unwrap();
        assert_eq!(resumed, PageToken { basis: successor_basis, ..page });
        let second = issuer.seal_page_in(&PageToken { offset: 4, ..resumed }, Some(&scope)).await.unwrap();
        assert_eq!(PageKeyId::from_token(&second).unwrap(), PageKeyId::from_token(&first).unwrap());
        current.store(30, Ordering::Release);
        assert!(issuer.check_readable().await.is_err());
        assert!(destination_tokens.resume_page_in(&second, Some(&scope)).await.is_err());
    }

    #[tokio::test]
    async fn rewrapping_a_page_key_keeps_its_scope_cut_and_retirement() {
        let parent = tempfile::tempdir().unwrap();
        let vault = parent.path().join("source");
        FileKms::create_directory(&vault).unwrap();
        let now = Arc::new(AtomicI64::new(20));
        let source = FileKms::open(&vault, {
            let now = now.clone();
            move || now.load(Ordering::Acquire)
        }).unwrap();
        let destination = LocalKms::new(|| 20);
        let third = LocalKms::new(|| 20);
        let first = Generation { database: Uuid::from_u128(1), number: 9 };
        let second = Generation { database: Uuid::from_u128(2), number: 1 };
        let third_custody = Generation { database: Uuid::from_u128(3), number: 1 };
        let history = Uuid::from_u128(4);
        destination.create(second).await.unwrap();
        third.create(third_custody).await.unwrap();
        let key = TokenKey::create(&source, first).await.unwrap();
        source.retire(first, 100).await.unwrap();
        let key = key.page_key(&source, history).await.unwrap();
        let labels = LabelScope { read: [b"reader".to_vec()].into(), ..Default::default() };
        let id = key.id();
        let cursor = PageCursor {
            page: PageToken { basis: Basis::new(id.scope(Some(&labels)), 8), clock: Timestamp(10), offset: 2, request: [7; 32] },
            expires_at: Timestamp(120),
        };
        let token = key.seal(cursor, Some(&labels), Timestamp(20)).unwrap();
        assert_eq!(PageKeyId::from_token(&token).unwrap(), id);
        let beyond = PageCursor { page: PageToken { basis: Basis::new(id.scope(Some(&labels)), 11), ..cursor.page }, ..cursor };
        let beyond = key.seal(beyond, Some(&labels), Timestamp(20)).unwrap();

        let wrapped = key.wrap(&destination, second, 10).await.unwrap();
        let bytes = serde_json::to_vec(&wrapped).unwrap();
        let reopened: WrappedPageKey = serde_json::from_slice(&bytes).unwrap();
        assert!(reopened.open(&third, id, Timestamp(20)).await.is_err());
        let loaded = reopened.open(&destination, id, Timestamp(20)).await.unwrap();
        assert_eq!(loaded.open(&token, Some(&labels), Timestamp(99)).unwrap(), cursor);
        assert!(loaded.open(&token, Some(&labels), Timestamp(100)).is_err());
        assert!(loaded.open(&token, None, Timestamp(20)).is_err());
        assert!(loaded.open(&beyond, Some(&labels), Timestamp(20)).is_err());
        assert!(reopened.open(&destination, PageKeyId { history: Uuid::from_u128(5), ..id }, Timestamp(20)).await.is_err());
        assert!(WrappedPageKey { retained_through: 11, ..reopened.clone() }.open(&destination, id, Timestamp(20)).await.is_err());

        let moved = loaded.wrap(&third, third_custody, 500).await.unwrap().open(&third, id, Timestamp(20)).await.unwrap();
        assert_eq!(moved.open(&token, Some(&labels), Timestamp(99)).unwrap(), cursor);
        assert!(moved.open(&beyond, Some(&labels), Timestamp(20)).is_err());
        now.store(100, Ordering::Release);
        source.destroy(first).await.unwrap();
        assert!(reopened.open(&destination, id, Timestamp(100)).await.is_err());
        assert!(moved.open(&token, Some(&labels), Timestamp(100)).is_err());
    }
}
