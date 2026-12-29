//! The host's C keystore. It wraps the key of a database directory, and no other key passes through it.
//!
//! # Safety
//! [`RtdbKeystore`] follows the callback and ownership contract in `include/rtdb_types.h`.
//! The bridge lends each callback its input slices and output storage only for that call.

use std::{cell::Cell, ffi::c_void};
use parking_lot::Mutex;
use zeroize::Zeroizing;
use crate::{RtdbSlice, errors, fault::{Answer, Fault}};

/// Names a key of the host for one of its callbacks.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct RtdbKey {
    pub id: RtdbSlice,
    pub algorithm: u32,
}

type Wrap = unsafe extern "C" fn(
    ctx: *mut c_void, key: RtdbKey, context: RtdbSlice, directory_key: *const u8, out: *mut u8, capacity: usize,
    written: *mut usize,
) -> i32;
type Unwrap = unsafe extern "C" fn(
    ctx: *mut c_void, key: RtdbKey, context: RtdbSlice, wrapped: RtdbSlice, directory_key: *mut u8,
) -> i32;
type Release = unsafe extern "C" fn(ctx: *mut c_void);

/// The host's keys, as `include/rtdb_types.h` declares them.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct RtdbKeystore {
    pub size: usize,
    pub ctx: *mut c_void,
    pub sign: Option<unsafe extern "C" fn(
        ctx: *mut c_void, key: RtdbKey, context: RtdbSlice, message: RtdbSlice, signature: *mut u8,
    ) -> i32>,
    pub agree: Option<unsafe extern "C" fn(
        ctx: *mut c_void, key: RtdbKey, context: RtdbSlice, peer_public: RtdbSlice, shared: *mut u8,
    ) -> i32>,
    pub wrap: Option<Wrap>,
    pub unwrap: Option<Unwrap>,
    pub destroy: Option<unsafe extern "C" fn(ctx: *mut c_void, key: RtdbKey) -> i32>,
    pub release: Option<Release>,
}

pub(crate) const WRAP_AES_256_GCM: u32 = 32;
pub(crate) const WRAP_CHACHA20_POLY1305: u32 = 33;
/// The longest wrapped form of a directory key.
pub(crate) const MAX_WRAPPED: usize = 4096;

thread_local! {
    static IN_CALLBACK: Cell<bool> = const { Cell::new(false) };
}

/// Refuses a call that a callback makes on its own thread. It could wait for a lock that its caller holds.
pub(crate) fn refuse_reentry() -> Answer<()> {
    if IN_CALLBACK.get() {
        return Err(Fault::refused(errors::REENTRANT_CALL, "A callback of the keystore must not call the library"));
    }
    Ok(())
}

fn in_callback<T>(call: impl FnOnce() -> T) -> T {
    let before = IN_CALLBACK.replace(true);
    let answer = call();
    IN_CALLBACK.set(before);
    answer
}

fn borrowed(bytes: &[u8]) -> RtdbSlice { RtdbSlice { data: bytes.as_ptr(), length: bytes.len() } }

/// A key of the host.
pub(crate) struct HostKey<'a> { pub id: &'a [u8], pub algorithm: u32 }

/// Ownership begins before the remaining callbacks are validated.
struct HostContext {
    ctx: *mut c_void,
    release: Release,
}

enum Request<'a> {
    Wrap { directory_key: &'a [u8; 32], out: &'a mut [u8], written: &'a mut usize },
    Unwrap { wrapped: &'a [u8], out: &'a mut [u8; 32] },
}

pub(crate) struct Bridge {
    host: HostContext,
    wrap: Wrap,
    unwrap: Unwrap,
    /// The host answers one call at a time.
    calling: Mutex<()>,
}

impl Bridge {
    /// Copies the struct at `keys` and assumes ownership of the context once a release callback is present.
    ///
    /// # Safety
    /// A non-null, aligned `keys` must have a readable size field.
    /// If the size matches, the entire initialized `RtdbKeystore` must be readable for the copy.
    /// The host must keep the callbacks and context valid through release and respect the bounds
    /// and lifetimes of the buffers lent to each callback.
    #[allow(unsafe_code)]
    pub(crate) unsafe fn adopt(keys: *const RtdbKeystore) -> Answer<Self> {
        let invalid = |message: &'static str| Fault::refused(errors::INVALID_KEYSTORE, message);
        if keys.is_null() || !keys.is_aligned() {
            return Err(invalid("The keystore is null or not aligned"));
        }
        // SAFETY: only the leading size word is guaranteed readable until it
        // matches. Then the host lends the entire initialized table for the copy.
        let RtdbKeystore { ctx, release, sign, agree, wrap, unwrap, .. } = unsafe {
            if keys.cast::<usize>().read() != size_of::<RtdbKeystore>() {
                return Err(invalid("The keystore has another size than sizeof(RtdbKeystore)"));
            }
            keys.read()
        };
        let release = release.ok_or_else(|| invalid("The keystore has no release"))?;
        let host = HostContext { ctx, release };
        let (Some(_), Some(_), Some(wrap), Some(unwrap)) = (sign, agree, wrap, unwrap) else {
            return Err(invalid("Only destroy may be null"));
        };
        Ok(Self { host, wrap, unwrap, calling: Mutex::new(()) })
    }

    #[allow(unsafe_code)]
    fn call(&self, key: &HostKey<'_>, context: &[u8], request: Request<'_>) -> Answer<()> {
        let key = RtdbKey { id: borrowed(key.id), algorithm: key.algorithm };
        let context = borrowed(context);
        let _calling = self.calling.lock();
        // SAFETY: the bridge owns the live context and serializes its callbacks.
        // Each request lends disjoint buffers through the call. The host writes
        // at most the supplied capacity for wrap and exactly 32 bytes for unwrap.
        let status = in_callback(|| unsafe {
            match request {
                Request::Wrap { directory_key, out, written } => {
                    (self.wrap)(self.host.ctx, key, context, directory_key.as_ptr(), out.as_mut_ptr(), out.len(), written)
                }
                Request::Unwrap { wrapped, out } => {
                    (self.unwrap)(self.host.ctx, key, context, borrowed(wrapped), out.as_mut_ptr())
                }
            }
        });
        match status {
            0 => Ok(()),
            1 => Err(Fault::refused(errors::KEYSTORE_REFUSED, "The keystore refused the call")),
            status => Err(Fault::failed(errors::KEYSTORE_FAILED, format!("The keystore answered {status}"))),
        }
    }

    #[forbid(unsafe_code)]
    pub(crate) fn wrap(&self, key: &HostKey<'_>, context: &[u8], directory_key: &[u8; 32]) -> Answer<Vec<u8>> {
        let mut wrapped = vec![0; MAX_WRAPPED];
        let mut written = 0;
        self.call(key, context, Request::Wrap { directory_key, out: &mut wrapped, written: &mut written })?;
        if written == 0 || written > MAX_WRAPPED {
            return Err(Fault::failed(errors::KEYSTORE_FAILED, "The keystore wrote no wrapped key, or one that is too long"));
        }
        wrapped.truncate(written);
        Ok(wrapped)
    }

    #[forbid(unsafe_code)]
    pub(crate) fn unwrap(&self, key: &HostKey<'_>, context: &[u8], wrapped: &[u8]) -> Answer<Zeroizing<[u8; 32]>> {
        let mut directory_key = Zeroizing::new([0; 32]);
        self.call(key, context, Request::Unwrap { wrapped, out: &mut directory_key })?;
        Ok(directory_key)
    }
}

impl Drop for HostContext {
    #[allow(unsafe_code)]
    fn drop(&mut self) {
        // SAFETY: adoption acquired this context once. Exclusive drop follows
        // the last callback, including when validation refused the table.
        in_callback(|| unsafe { (self.release)(self.ctx) });
    }
}

#[cfg(test)]
#[allow(unsafe_code)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use super::*;

    #[derive(Default)]
    struct Seen { released: AtomicUsize, reentered: AtomicUsize, guarded_releases: AtomicUsize }

    unsafe extern "C" fn sign(_: *mut c_void, _: RtdbKey, _: RtdbSlice, _: RtdbSlice, _: *mut u8) -> i32 { 3 }
    unsafe extern "C" fn agree(_: *mut c_void, _: RtdbKey, _: RtdbSlice, _: RtdbSlice, _: *mut u8) -> i32 { 3 }
    unsafe extern "C" fn wrap(
        ctx: *mut c_void, key: RtdbKey, _: RtdbSlice, directory_key: *const u8, out: *mut u8, capacity: usize, written: *mut usize,
    ) -> i32 {
        // SAFETY: the test gives its own `Seen`, and the bridge 32 bytes to read and `capacity` to write.
        unsafe {
            (*ctx.cast::<Seen>()).reentered.fetch_add(usize::from(refuse_reentry().is_err()), Ordering::Relaxed);
            out.copy_from_nonoverlapping(directory_key, 32);
            *written = if key.algorithm == WRAP_AES_256_GCM { 32 } else { capacity + 1 };
        }
        0
    }
    unsafe extern "C" fn unwrap(_: *mut c_void, key: RtdbKey, _: RtdbSlice, wrapped: RtdbSlice, out: *mut u8) -> i32 {
        // SAFETY: the bridge gives the wrapped key and 32 bytes.
        unsafe { out.copy_from_nonoverlapping(wrapped.data, 32) };
        i32::from(key.algorithm != WRAP_AES_256_GCM)
    }
    unsafe extern "C" fn release(ctx: *mut c_void) {
        // SAFETY: the test gives its own `Seen`.
        let seen = unsafe { &*ctx.cast::<Seen>() };
        seen.released.fetch_add(1, Ordering::Relaxed);
        seen.guarded_releases.fetch_add(usize::from(refuse_reentry().is_err()), Ordering::Relaxed);
    }

    fn callbacks(seen: &Seen) -> RtdbKeystore {
        RtdbKeystore {
            size: size_of::<RtdbKeystore>(), ctx: (&raw const *seen).cast_mut().cast(),
            sign: Some(sign), agree: Some(agree), wrap: Some(wrap), unwrap: Some(unwrap), destroy: None, release: Some(release),
        }
    }

    #[test]
    fn a_keystore_answers_and_is_released_once() {
        let seen = Seen::default();
        let keys = callbacks(&seen);
        // SAFETY: the struct is whole.
        let bridge = unsafe { Bridge::adopt(&keys) }.unwrap();
        let key = HostKey { id: b"host", algorithm: WRAP_AES_256_GCM };
        let wrapped = bridge.wrap(&key, b"context", &[7; 32]).unwrap();
        assert_eq!(wrapped, [7; 32]);
        assert_eq!(*bridge.unwrap(&key, b"context", &wrapped).unwrap(), [7; 32]);
        let other = HostKey { id: b"host", algorithm: WRAP_CHACHA20_POLY1305 };
        assert_eq!(bridge.wrap(&other, b"context", &[7; 32]).unwrap_err().anomaly.code, errors::KEYSTORE_FAILED);
        assert_eq!(bridge.unwrap(&other, b"context", &wrapped).unwrap_err().anomaly.code, errors::KEYSTORE_REFUSED);
        assert_eq!(seen.reentered.load(Ordering::Relaxed), 2, "a callback may not call the library");
        assert!(refuse_reentry().is_ok(), "and its thread may, afterwards");
        assert_eq!(seen.released.load(Ordering::Relaxed), 0);
        drop(bridge);
        assert_eq!(seen.released.load(Ordering::Relaxed), 1);
        assert_eq!(seen.guarded_releases.load(Ordering::Relaxed), 1);
        assert!(refuse_reentry().is_ok());
    }

    #[test]
    fn a_size_mismatch_requires_only_the_first_word() {
        let mut storage = std::mem::MaybeUninit::<RtdbKeystore>::uninit();
        let keys = storage.as_mut_ptr();
        // SAFETY: only the size field is initialized and it excludes a full table.
        let result = unsafe {
            (&raw mut (*keys).size).write(size_of::<usize>());
            Bridge::adopt(keys)
        };
        assert_eq!(result.err().unwrap().anomaly.code, errors::INVALID_KEYSTORE);
    }

    #[test]
    fn only_destroy_may_be_null() {
        let seen = Seen::default();
        let whole = callbacks(&seen);
        // SAFETY: each struct is whole or null.
        let adopts = |keys: *const RtdbKeystore| unsafe { Bridge::adopt(keys) }.is_ok();
        assert!(!adopts(std::ptr::null()));
        assert!(!adopts(&RtdbKeystore { size: whole.size - 1, ..whole }));
        assert!(!adopts(&RtdbKeystore { release: None, ..whole }));
        assert_eq!(seen.released.load(Ordering::Relaxed), 0, "what is not taken is not released");
        assert!(!adopts(&RtdbKeystore { sign: None, ..whole }));
        assert!(!adopts(&RtdbKeystore { agree: None, ..whole }));
        assert!(!adopts(&RtdbKeystore { wrap: None, ..whole }));
        assert!(!adopts(&RtdbKeystore { unwrap: None, ..whole }));
        assert_eq!(seen.released.load(Ordering::Relaxed), 4);
        assert_eq!(seen.guarded_releases.load(Ordering::Relaxed), 4);
        assert!(refuse_reentry().is_ok());
    }
}
