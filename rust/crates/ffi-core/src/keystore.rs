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
    pub wrap: Option<unsafe extern "C" fn(
        ctx: *mut c_void, key: RtdbKey, context: RtdbSlice, directory_key: *const u8, out: *mut u8, capacity: usize,
        written: *mut usize,
    ) -> i32>,
    pub unwrap: Option<unsafe extern "C" fn(
        ctx: *mut c_void, key: RtdbKey, context: RtdbSlice, wrapped: RtdbSlice, directory_key: *mut u8,
    ) -> i32>,
    pub destroy: Option<unsafe extern "C" fn(ctx: *mut c_void, key: RtdbKey) -> i32>,
    pub release: Option<unsafe extern "C" fn(ctx: *mut c_void)>,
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

/// The library's copy of the struct. Dropping it releases `ctx`, once.
pub(crate) struct Bridge {
    callbacks: RtdbKeystore,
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
        // SAFETY: `size` is the first field, and the caller promises it.
        if unsafe { (&raw const (*keys).size).read() } != size_of::<RtdbKeystore>() {
            return Err(invalid("The keystore has another size than sizeof(RtdbKeystore)"));
        }
        // SAFETY: the matching size obliges the caller to supply the whole initialized struct.
        let callbacks = unsafe { keys.read() };
        if callbacks.release.is_none() {
            return Err(invalid("The keystore has no release"));
        }
        let bridge = Self { callbacks, calling: Mutex::new(()) };
        let RtdbKeystore { sign, agree, wrap, unwrap, .. } = bridge.callbacks;
        if sign.is_none() || agree.is_none() || wrap.is_none() || unwrap.is_none() {
            return Err(invalid("Only destroy may be null"));
        }
        Ok(bridge)
    }

    fn call(&self, call: impl FnOnce() -> i32) -> Answer<()> {
        let _calling = self.calling.lock();
        match in_callback(call) {
            0 => Ok(()),
            1 => Err(Fault::refused(errors::KEYSTORE_REFUSED, "The keystore refused the call")),
            status => Err(Fault::failed(errors::KEYSTORE_FAILED, format!("The keystore answered {status}"))),
        }
    }

    #[allow(unsafe_code)]
    pub(crate) fn wrap(&self, key: &HostKey<'_>, context: &[u8], directory_key: &[u8; 32]) -> Answer<Vec<u8>> {
        let wrap = self.callbacks.wrap.ok_or_else(missing)?;
        let key = RtdbKey { id: borrowed(key.id), algorithm: key.algorithm };
        let mut wrapped = vec![0; MAX_WRAPPED];
        let mut written = 0;
        // SAFETY: the slices outlive the call, and the callback writes at most `capacity` bytes.
        self.call(|| unsafe {
            wrap(self.callbacks.ctx, key, borrowed(context), directory_key.as_ptr(), wrapped.as_mut_ptr(), wrapped.len(), &mut written)
        })?;
        if written == 0 || written > MAX_WRAPPED {
            return Err(Fault::failed(errors::KEYSTORE_FAILED, "The keystore wrote no wrapped key, or one that is too long"));
        }
        wrapped.truncate(written);
        Ok(wrapped)
    }

    #[allow(unsafe_code)]
    pub(crate) fn unwrap(&self, key: &HostKey<'_>, context: &[u8], wrapped: &[u8]) -> Answer<Zeroizing<[u8; 32]>> {
        let unwrap = self.callbacks.unwrap.ok_or_else(missing)?;
        let key = RtdbKey { id: borrowed(key.id), algorithm: key.algorithm };
        let mut directory_key = Zeroizing::new([0; 32]);
        // SAFETY: the slices outlive the call, and the callback writes exactly 32 bytes.
        self.call(|| unsafe {
            unwrap(self.callbacks.ctx, key, borrowed(context), borrowed(wrapped), directory_key.as_mut_ptr())
        })?;
        Ok(directory_key)
    }
}

fn missing() -> Fault { Fault::failed(errors::KEYSTORE_FAILED, "The callback is null") }

impl Drop for Bridge {
    #[allow(unsafe_code)]
    fn drop(&mut self) {
        if let Some(release) = self.callbacks.release {
            // SAFETY: nothing else holds the bridge, so this is the last call.
            in_callback(|| unsafe { release(self.callbacks.ctx) });
        }
    }
}

#[cfg(test)]
#[allow(unsafe_code)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use super::*;

    #[derive(Default)]
    struct Seen { released: AtomicUsize, reentered: AtomicUsize }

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
        unsafe { (*ctx.cast::<Seen>()).released.fetch_add(1, Ordering::Relaxed) };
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
    }
}
