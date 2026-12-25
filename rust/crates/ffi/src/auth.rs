//! Authentication entries of the ABI table.
//!
//! # Safety
//! The callers of these functions keep the contract that `lib.rs` states for the whole table.
#![allow(unsafe_code)]

use parking_lot::Mutex;
use rtdb_auth::{DeviceAuthorization, Principal, Secret};
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::ipc::funded::RetainedBytes;
use rtdb_value::error::Result;
use std::sync::{Arc, Weak};
use tokio_util::sync::CancellationToken;

use crate::{add, call, cancelled, closed, invalid, optional_text, output, text};
use crate::handles::{self, Handle, NativeBytes};
use crate::region::{EmbeddedRegion, blocking_caller};
use crate::statement::SessionHandle;

pub(crate) struct PrincipalHandle {
    region: Weak<EmbeddedRegion>,
    principal: Arc<Principal>,
    pub(crate) memory: Arc<MemoryBudget>,
}

pub(crate) struct DeviceHandle {
    region: Weak<EmbeddedRegion>,
    pending: Mutex<Option<DeviceAuthorization>>,
    cancellation: CancellationToken,
    pub(crate) memory: Arc<MemoryBudget>,
}

impl DeviceHandle {
    pub(crate) fn close(&self) {
        self.cancellation.cancel();
        drop(self.pending.lock().take());
    }
}

impl Drop for DeviceHandle {
    fn drop(&mut self) { self.close(); }
}

fn retain_principal(region: &Arc<EmbeddedRegion>, principal: Arc<Principal>) -> Result<u64> {
    handles::insert(Handle::Principal(Arc::new(PrincipalHandle {
        region: Arc::downgrade(region), principal, memory: Arc::clone(region.memory()),
    })))
}

fn owned_text(value: &str, memory: &Arc<MemoryBudget>) -> Result<u64> {
    let reservation = memory.reserve(add(value.len(), 256)?)?;
    let value = RetainedBytes::with_reservation(value.as_bytes().to_vec(), reservation)?;
    handles::insert(Handle::Bytes(Arc::new(NativeBytes { value, memory: Arc::clone(memory) })))
}

/// # Safety
/// Both spans are inputs of the table's contract.
pub(crate) unsafe fn authenticate(
    region: &EmbeddedRegion, mode: u32, user: *const u8, user_length: usize, secret: *const u8, secret_length: usize,
    remote: *const u8, remote_length: usize,
) -> Result<Arc<Principal>> {
    let authenticator = region.server.authenticator();
    match mode {
        0 => { blocking_caller()?; authenticator.authenticate_default_trust() }
        2 | 3 => {
            // SAFETY: the caller's contract.
            let user = unsafe { text(user, user_length)? };
            // SAFETY: the caller's contract.
            let secret = unsafe { text(secret, secret_length)? };
            let _input = region.memory().reserve(add(256, add(user.len(), secret.len())?)?)?;
            let user = user.to_owned();
            let secret = Secret::new(secret);
            // SAFETY: the caller's contract.
            let remote = unsafe { optional_text(remote, remote_length)? }.map(str::to_owned);
            let authenticator = Arc::clone(authenticator);
            let cancellation = region.server.node().cancellation().clone();
            region.run(move || async move {
                cancellation.run_until_cancelled(async {
                    let outcome = if mode == 2 { authenticator.password_login(&user, secret.expose(), remote.as_deref()).await? }
                        else { authenticator.resolve_client_credentials(&user, secret.expose(), remote.as_deref()).await? };
                    authenticator.admit_configured(outcome)
                }).await.ok_or_else(cancelled)?
            })
        }
        _ => Err(invalid("Unknown embedded authentication mode")),
    }
}

pub(crate) unsafe extern "C" fn database_authenticate(
    database: u64, mode: u32, user: *const u8, user_length: usize, secret: *const u8, secret_length: usize,
    remote: *const u8, remote_length: usize, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe { call(error, || {
        let out = output(out)?;
        *out = 0;
        let database = handles::database(database)?;
        let _admitted = database.0.enter()?;
        let principal = authenticate(&database.0, mode, user, user_length, secret, secret_length, remote, remote_length)?;
        *out = retain_principal(&database.0, principal)?;
        Ok(())
    }) }
}

pub(crate) unsafe extern "C" fn principal_user_id(handle: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe { call(error, || {
        let out = output(out)?;
        *out = 0;
        let Handle::Principal(principal) = handles::get(handle)? else { return Err(invalid("Expected a principal handle")); };
        if let Some(user) = principal.principal.user_id() { *out = owned_text(user, &principal.memory)?; }
        Ok(())
    }) }
}

pub(crate) unsafe extern "C" fn session_open_as(
    database: u64,
    name: *const u8,
    name_length: usize,
    application_name: *const u8,
    application_name_length: usize,
    principal: u64,
    out: *mut u64,
    error: *mut u64,
) -> i32 {
    unsafe { call(error, || {
        let out = output(out)?;
        *out = 0;
        blocking_caller()?;
        let database = handles::database(database)?;
        let _admitted = database.0.enter()?;
        let Handle::Principal(principal) = handles::get(principal)? else { return Err(invalid("Expected a principal handle")); };
        if !principal.region.ptr_eq(&Arc::downgrade(&database.0)) {
            return Err(invalid("Principal belongs to another embedded node"));
        }
        let db_name = text(name, name_length)?;
        let app_name = text(application_name, application_name_length)?;
        if db_name.is_empty() { return Err(invalid("session_open_as requires a non-empty database name")); }
        if app_name.is_empty() { return Err(invalid("session_open_as requires a non-empty application_name")); }
        let identity = Arc::clone(&principal.principal);
        let session = database.0.server.node().session(database.0.catalog(db_name)?, identity)?;
        *out = handles::insert(Handle::Session(SessionHandle::new(Arc::clone(&database.0), session, db_name, app_name)?))?;
        Ok(())
    }) }
}

pub(crate) unsafe extern "C" fn database_start_device_auth(
    database: u64, user: *const u8, user_length: usize, remote: *const u8, remote_length: usize, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe { call(error, || {
        let out = output(out)?;
        *out = 0;
        let database = handles::database(database)?;
        let _admitted = database.0.enter()?;
        let user = text(user, user_length)?;
        let _input = database.0.memory().reserve(add(user.len(), 256)?)?;
        let user = user.to_owned();
        let remote = optional_text(remote, remote_length)?.map(str::to_owned);
        let token = database.0.server.node().cancellation().child_token();
        let cancellation = token.clone();
        let authenticator = Arc::clone(database.0.server.authenticator());
        let authorization = database.0.run(move || async move {
            cancellation.run_until_cancelled(authenticator.start_device_auth(&user, remote.as_deref())).await.ok_or_else(cancelled)?
        })?;
        *out = handles::insert(Handle::Device(Arc::new(DeviceHandle {
            region: Arc::downgrade(&database.0), pending: Mutex::new(Some(authorization)), cancellation: token,
            memory: Arc::clone(database.0.memory()),
        })))?;
        Ok(())
    }) }
}

pub(crate) unsafe extern "C" fn device_auth_url(handle: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe { call(error, || {
        let out = output(out)?;
        *out = 0;
        let Handle::Device(device) = handles::get(handle)? else { return Err(invalid("Expected a device authorization handle")); };
        let region = device.region.upgrade().ok_or_else(closed)?;
        let _admitted = region.enter()?;
        let pending = device.pending.lock();
        let authorization = pending.as_ref().ok_or_else(closed)?;
        *out = owned_text(authorization.url().as_str(), &device.memory)?;
        Ok(())
    }) }
}

pub(crate) unsafe extern "C" fn device_auth_wait(handle: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe { call(error, || {
        let out = output(out)?;
        *out = 0;
        blocking_caller()?;
        let Handle::Device(device) = handles::get(handle)? else { return Err(invalid("Expected a device authorization handle")); };
        let region = device.region.upgrade().ok_or_else(closed)?;
        let _admitted = region.enter()?;
        let authorization = device.pending.lock().take().ok_or_else(closed)?;
        let token = device.cancellation.clone();
        drop(device);
        let authenticator = Arc::clone(region.server.authenticator());
        let principal = region.run(move || async move { authenticator.admit_configured(authorization.await_login(&token).await?) })?;
        *out = retain_principal(&region, principal)?;
        Ok(())
    }) }
}

pub(crate) unsafe extern "C" fn session_user_id(handle: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe { call(error, || {
        let out = output(out)?;
        *out = 0;
        blocking_caller()?;
        let session = handles::session(handle)?;
        let _admitted = session.region.enter()?;
        session.ensure_open()?;
        let state = session.blocking_session()?;
        if let Some(user) = state.state().user() { *out = owned_text(user, session.region.memory())?; }
        Ok(())
    }) }
}
