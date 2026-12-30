//! The host's C keystore. It wraps the key of a database directory, and no other key passes through it.
//!
//! # Safety
//! [`RtdbKeystore`] follows the callback and ownership contract in `include/rtdb_types.h`.
//! The bridge lends each callback its input slices and output storage only for that call.

use std::{cell::Cell, ffi::c_void};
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
#[forbid(unsafe_code)]
pub(crate) fn refuse_reentry() -> Answer<()> {
    if IN_CALLBACK.get() {
        return Err(Fault::refused(errors::REENTRANT_CALL, "A callback of the keystore must not call the library"));
    }
    Ok(())
}

#[forbid(unsafe_code)]
fn in_callback<T>(call: impl FnOnce() -> T) -> T {
    let before = IN_CALLBACK.replace(true);
    let answer = call();
    IN_CALLBACK.set(before);
    answer
}

#[forbid(unsafe_code)]
fn borrowed(bytes: &[u8]) -> RtdbSlice { RtdbSlice { data: bytes.as_ptr(), length: bytes.len() } }

/// A key of the host.
pub(crate) struct HostKey<'a> { pub id: &'a [u8], pub algorithm: u32 }

pub(crate) use callbacks::Bridge;

// Only adoption can pair a host context with the callbacks that operate on it.
mod callbacks {
    use parking_lot::Mutex;
    use zeroize::Zeroizing;

    use super::{Answer, Fault, HostKey, MAX_WRAPPED, Release, RtdbKey, RtdbKeystore, Unwrap, Wrap};
    use super::{borrowed, c_void, errors, in_callback};

    /// Ownership begins before the remaining callbacks are validated.
    struct HostContext<'call> {
        _scope: crate::boundary::CallScope<'call>,
        ctx: *mut c_void,
        release: Release,
    }

    enum Request<'a> {
        Wrap { directory_key: &'a [u8; 32], out: &'a mut [u8; MAX_WRAPPED], written: &'a mut usize },
        Unwrap { wrapped: &'a [u8], out: &'a mut [u8; 32] },
    }

    pub(crate) struct Bridge<'call> {
        host: HostContext<'call>,
        wrap: Wrap,
        unwrap: Unwrap,
        /// The host answers one call at a time.
        calling: Mutex<()>,
    }

    impl<'call> Bridge<'call> {
        /// Consumes the call's one offer of a host context before validating callbacks.
        #[forbid(unsafe_code)]
        pub(crate) fn adopt(argument: crate::boundary::Argument<'call, *const RtdbKeystore>) -> Answer<Self> {
            let (RtdbKeystore { ctx, release, sign, agree, wrap, unwrap, .. }, scope) = argument.into_keystore()?;
            let invalid = |message: &'static str| Fault::refused(errors::INVALID_KEYSTORE, message);
            let release = release.ok_or_else(|| invalid("The keystore has no release"))?;
            let host = HostContext { _scope: scope, ctx, release };
            let (Some(_), Some(_), Some(wrap), Some(unwrap)) = (sign, agree, wrap, unwrap) else {
                return Err(invalid("Only destroy may be null"));
            };
            Ok(Self { host, wrap, unwrap, calling: Mutex::new(()) })
        }

        fn call(&self, key: &HostKey<'_>, context: &[u8], request: Request<'_>) -> Answer<()> {
            #[forbid(unsafe_code)]
            let (key, context, _calling) = (
                RtdbKey { id: borrowed(key.id), algorithm: key.algorithm },
                borrowed(context),
                self.calling.lock(),
            );
            let status = in_callback(|| match request {
                Request::Wrap { directory_key, out, written } => {
                    #[forbid(unsafe_code)]
                    let (input, capacity, output) = (directory_key.as_ptr(), out.len(), out.as_mut_ptr());
                    // SAFETY: the locked bridge keeps the context live. The host borrows
                    // the key ID, context bytes and 32-byte input only for this call.
                    // It writes within the exclusive output and separate length slot.
                    #[allow(unsafe_code)]
                    unsafe { (self.wrap)(self.host.ctx, key, context, input, output, capacity, written) }
                }
                Request::Unwrap { wrapped, out } => {
                    #[forbid(unsafe_code)]
                    let (input, output) = (borrowed(wrapped), out.as_mut_ptr());
                    // SAFETY: the locked bridge keeps the context live. The host borrows
                    // the key ID, context bytes and wrapped input only for this call.
                    // Its exclusive 32-byte output is disjoint from all three inputs.
                    #[allow(unsafe_code)]
                    unsafe { (self.unwrap)(self.host.ctx, key, context, input, output) }
                }
            });
            #[forbid(unsafe_code)]
            {
                match status {
                    0 => Ok(()),
                    1 => Err(Fault::refused(errors::KEYSTORE_REFUSED, "The keystore refused the call")),
                    status => Err(Fault::failed(errors::KEYSTORE_FAILED, format!("The keystore answered {status}"))),
                }
            }
        }

        #[forbid(unsafe_code)]
        pub(crate) fn wrap(&self, key: &HostKey<'_>, context: &[u8], directory_key: &[u8; 32]) -> Answer<Vec<u8>> {
            let mut wrapped = Box::new([0; MAX_WRAPPED]);
            let mut written = 0;
            self.call(key, context, Request::Wrap { directory_key, out: &mut wrapped, written: &mut written })?;
            if written == 0 || written > MAX_WRAPPED {
                return Err(Fault::failed(errors::KEYSTORE_FAILED, "The keystore wrote no wrapped key, or one that is too long"));
            }
            let wrapped: Box<[u8]> = wrapped;
            let mut wrapped = wrapped.into_vec();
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

    impl Drop for HostContext<'_> {
        fn drop(&mut self) {
            // SAFETY: adoption acquired this context once. Exclusive drop follows
            // the last callback, including when validation refused the table.
            #[allow(unsafe_code)]
            in_callback(|| unsafe { (self.release)(self.ctx) });
        }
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
        if wrapped.length != 32 { return 1; }
        // SAFETY: the checked input spans 32 bytes and the bridge lends
        // a distinct 32-byte output for the duration of this callback.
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

    /// # Safety
    /// Supply the same size word, table and callback lifetime as database_open.
    unsafe fn with_keys<R>(keys: *const RtdbKeystore, work: impl for<'a> FnOnce(Answer<Bridge<'a>>) -> R) -> R {
        let mut result = None;
        // SAFETY: each addressable input lends its size word and any matching table, and
        // keeps Seen live through release. No diagnostic slot is requested.
        let status = unsafe {
            let config = RtdbSlice { data: std::ptr::null(), length: 0 };
            let args = (config, keys, 1024_usize, std::ptr::null_mut::<u64>());
            crate::call::<crate::RtdbEmbeddedAbi, _>(args, std::ptr::null_mut(), |_, args| {
                let (_, keys, _, _) = args.split();
                result = Some(work(Bridge::adopt(keys)));
                Ok(())
            })
        };
        assert_eq!(status, 0);
        result.unwrap()
    }

    #[test]
    fn a_keystore_answers_and_is_released_once() {
        let seen = Seen::default();
        let keys = callbacks(&seen);
        let exercise = |result: Answer<Bridge<'_>>| {
            let bridge = result.unwrap();
            let key = HostKey { id: b"host", algorithm: WRAP_AES_256_GCM };
            let wrapped = bridge.wrap(&key, b"context", &[7; 32]).unwrap();
            assert_eq!(wrapped, [7; 32]);
            assert_eq!(*bridge.unwrap(&key, b"context", &wrapped).unwrap(), [7; 32]);
            assert_eq!(bridge.unwrap(&key, b"context", &[7; 31]).unwrap_err().anomaly.code, errors::KEYSTORE_REFUSED);
            let other = HostKey { id: b"host", algorithm: WRAP_CHACHA20_POLY1305 };
            assert_eq!(bridge.wrap(&other, b"context", &[7; 32]).unwrap_err().anomaly.code, errors::KEYSTORE_FAILED);
            assert_eq!(bridge.unwrap(&other, b"context", &wrapped).unwrap_err().anomaly.code, errors::KEYSTORE_REFUSED);
            assert_eq!(seen.reentered.load(Ordering::Relaxed), 2, "a callback may not call the library");
            assert!(refuse_reentry().is_ok(), "and its thread may, afterwards");
            assert_eq!(seen.released.load(Ordering::Relaxed), 0);
        };
        // SAFETY: the whole table and Seen outlive the call.
        unsafe { with_keys(&keys, exercise) };
        assert_eq!(seen.released.load(Ordering::Relaxed), 1);
        assert_eq!(seen.guarded_releases.load(Ordering::Relaxed), 1);
        assert!(refuse_reentry().is_ok());
    }

    #[test]
    fn wrap_lends_the_full_abi_capacity_and_accepts_the_last_byte() {
        unsafe extern "C" fn fill(
            _: *mut c_void, _: RtdbKey, _: RtdbSlice, _: *const u8, out: *mut u8, capacity: usize, written: *mut usize,
        ) -> i32 {
            if capacity != 4096 { return 3; }
            // SAFETY: the bridge lends capacity writable bytes and a separate length slot.
            unsafe {
                out.write_bytes(0xa5, capacity);
                *written = capacity;
            }
            0
        }

        let seen = Seen::default();
        let keys = RtdbKeystore { wrap: Some(fill), ..callbacks(&seen) };
        let key = HostKey { id: b"host", algorithm: WRAP_AES_256_GCM };
        // SAFETY: the table and Seen remain live through release.
        let wrapped = unsafe { with_keys(&keys, |bridge| bridge.unwrap().wrap(&key, b"context", &[7; 32])) };
        assert_eq!(wrapped.unwrap(), vec![0xa5; 4096]);
        assert_eq!(seen.released.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_size_mismatch_requires_only_the_first_word() {
        let mut storage = std::mem::MaybeUninit::<RtdbKeystore>::uninit();
        let keys = storage.as_mut_ptr();
        // SAFETY: only the size field is initialized and it excludes a full table.
        let result = unsafe {
            (&raw mut (*keys).size).write(size_of::<usize>());
            with_keys(keys, |result| result.err().unwrap().anomaly.code)
        };
        assert_eq!(result, errors::INVALID_KEYSTORE);
    }

    #[test]
    fn directory_open_adopts_before_output_and_config_validation() {
        let seen = Seen::default();
        let config = borrowed(&[0xff]);
        let mut out = u64::MAX;
        let open = |keys: &RtdbKeystore, output: *mut u64| {
            // SAFETY: the test lends a complete table, live context and malformed
            // protobuf bytes, with a disjoint result slot or a null pointer.
            unsafe { (crate::EMBEDDED.database_open)(config, keys, 1024, output, std::ptr::null_mut()) }
        };
        let short = RtdbKeystore { size: size_of::<usize>(), ..callbacks(&seen) };
        assert_eq!(open(&short, &mut out), crate::fault::Status::Refused as i32);
        assert_eq!(seen.released.load(Ordering::Relaxed), 0);
        assert_eq!(open(&callbacks(&seen), std::ptr::null_mut()), crate::fault::Status::Refused as i32);
        assert_eq!(seen.released.load(Ordering::Relaxed), 1);
        assert_eq!(open(&callbacks(&seen), &mut out), crate::fault::Status::Refused as i32);
        assert_eq!(out, 0);
        assert_eq!(seen.released.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn wrapping_keystore_is_refused_before_reading_its_size() {
        let last = usize::MAX - (align_of::<RtdbKeystore>() - 1);
        for address in [last, last - align_of::<RtdbKeystore>()] {
            let keys = std::ptr::without_provenance::<RtdbKeystore>(address);
            // SAFETY: the table wraps in both cases, even when the size word alone fits.
            let fault = unsafe { with_keys(keys, |result| result.err().unwrap()) };
            assert_eq!(fault.anomaly.code, errors::INVALID_KEYSTORE);
        }
    }

    #[test]
    fn misaligned_keystore_is_refused_before_reading_its_size() {
        let seen = Seen::default();
        let whole = callbacks(&seen);
        let keys = std::ptr::from_ref(&whole).wrapping_byte_add(1);
        // SAFETY: a misaligned pointer lends no readable fields.
        let fault = unsafe { with_keys(keys, |result| result.err().unwrap()) };
        assert_eq!(fault.anomaly.code, errors::INVALID_KEYSTORE);
        assert_eq!(seen.released.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn only_destroy_may_be_null() {
        let seen = Seen::default();
        let whole = callbacks(&seen);
        // SAFETY: each struct is whole or null.
        let adopts = |keys: *const RtdbKeystore| unsafe { with_keys(keys, |result| result.is_ok()) };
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
