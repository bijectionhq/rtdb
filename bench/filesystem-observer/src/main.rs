mod configuration;
mod workload;
#[cfg(target_os = "linux")]
mod filesystem;
#[cfg(target_os = "linux")]
pub mod driver;

use serde::{Deserialize, Serialize};
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::sync::{Arc, Mutex};

pub const BOUNDARY: &str = "successful_backing_filesystem_payload_and_requests";

/// Owned configuration for one isolated measurement lifetime.
/// Paths and process privileges are checked by `driver::run` before mounting.
/// Limits count retained inodes, open handles, and bytes per payload request, respectively.
/// The caller owns the empty backing/mount directories and retains them until the driver returns.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub namespace: String,
    pub storage_placement: String,
    pub backing: PathBuf,
    pub mount: PathBuf,
    pub ready: PathBuf,
    pub final_receipt: PathBuf,
    pub expected_binary_sha256: String,
    pub max_inodes: usize,
    pub max_handles: usize,
    pub max_io_bytes: usize,
}
impl Config {
    /// Checks scalar identities and allocation limits without performing I/O.
    /// Path existence, isolation, and mount privileges are checked when the driver starts.
    /// Invalid values return `io::Error`; no configuration is changed.
    pub fn validate(&self) -> std::io::Result<()> {
        if self.namespace.is_empty() || self.namespace.len() > 128 || !self.namespace.bytes().all(|c|c.is_ascii_alphanumeric() || c == b'-')
            || self.storage_placement.is_empty() || self.storage_placement.len() > 1024
            || !(16..=1_000_000).contains(&self.max_inodes) || !(16..=65_536).contains(&self.max_handles)
            || !(4096..=1024*1024).contains(&self.max_io_bytes)
            || self.expected_binary_sha256.len() != 64 || !self.expected_binary_sha256.bytes().all(|c|c.is_ascii_digit() || (b'a'..=b'f').contains(&c)) {
            return Err(std::io::Error::other("invalid bounded filesystem observer configuration"));
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
#[derive(Clone, Default, Serialize)]
pub(crate) struct Counters {
    pub successful_read_bytes: u64,
    pub successful_read_requests: u64,
    pub successful_write_bytes: u64,
    pub successful_write_requests: u64,
    pub successful_metadata_requests: u64,
    pub failed_requests: u64,
    pub failed_request_bytes: u64,
    pub failed_response_bytes: u64,
    pub rejected_requests: u64,
    pub rejected_connections: u64,
    pub in_flight_requests: u64,
    pub overflowed: bool,
}

#[cfg(target_os = "linux")]
#[derive(Clone, Default)]
pub(crate) struct Measurements(Arc<Mutex<Counters>>);
#[cfg(target_os = "linux")]
impl Measurements {
    pub fn snapshot(&self) -> Counters { self.0.lock().unwrap_or_else(|e|e.into_inner()).clone() }
    pub fn request(&self) -> RequestGuard {
        self.update(|v| add(&mut v.in_flight_requests, 1, &mut v.overflowed));
        RequestGuard(self.clone())
    }
    pub fn read(&self, bytes: usize) { self.update(|v| { add(&mut v.successful_read_requests,1,&mut v.overflowed); add(&mut v.successful_read_bytes,bytes as u64,&mut v.overflowed); }); }
    pub fn write(&self, bytes: usize) { self.update(|v| { add(&mut v.successful_write_requests,1,&mut v.overflowed); add(&mut v.successful_write_bytes,bytes as u64,&mut v.overflowed); }); }
    pub fn metadata(&self) { self.update(|v|add(&mut v.successful_metadata_requests,1,&mut v.overflowed)); }
    pub fn failed(&self) { self.update(|v|add(&mut v.failed_requests,1,&mut v.overflowed)); }
    pub fn rejected(&self) { self.update(|v|add(&mut v.rejected_requests,1,&mut v.overflowed)); }
    fn update(&self, f: impl FnOnce(&mut Counters)) { f(&mut self.0.lock().unwrap_or_else(|e|e.into_inner())); }
}
#[cfg(target_os = "linux")]
fn add(value: &mut u64, n: u64, overflow: &mut bool) { match value.checked_add(n) { Some(next)=>*value=next, None=>*overflow=true } }
#[cfg(target_os = "linux")]
pub(crate) struct RequestGuard(Measurements);
#[cfg(target_os = "linux")]
impl Drop for RequestGuard {
    fn drop(&mut self) { self.0.update(|v|v.in_flight_requests-=1); }
}

use std::{collections::BTreeMap, fs::File, io::{Read,Write}, path::Path};
type Error=Box<dyn std::error::Error+Send+Sync>;
fn read(path:&Path,limit:u64)->Result<Vec<u8>,Error> {
    let mut bytes=Vec::new(); File::open(path)?.take(limit+1).read_to_end(&mut bytes)?;
    if bytes.len() as u64>limit {return Err("observer input exceeds bound".into());} Ok(bytes)
}
fn output(value:&serde_json::Value)->Result<(),Error> {let mut out=std::io::stdout().lock();serde_json::to_writer(&mut out,value)?;out.write_all(b"\n")?;Ok(())}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Validation {
    configuration: std::path::PathBuf,
    environment: BTreeMap<String, String>,
    database: String,
}
#[cfg(target_os="linux")]
static STOP:std::sync::atomic::AtomicBool=std::sync::atomic::AtomicBool::new(false);
#[cfg(target_os="linux")]
extern "C" fn stop(_:i32) {STOP.store(true,std::sync::atomic::Ordering::Release);}
fn main()->Result<(),Error> {
    let mut args=std::env::args_os().skip(1);
    let command=args.next().ok_or("expected identity, validate-config, validate-workload, or run")?;
    if command=="validate-workload" {
        let path=args.next().ok_or("missing workload proof request")?;
        if args.next().is_some(){return Err("unexpected argument".into());}
        return output(&workload::validate_workload(&read(Path::new(&path),16*1024*1024)?)?);
    }
    if command=="validate-config" {
        let path=args.next().ok_or("missing validation request")?;
        if args.next().is_some(){return Err("unexpected argument".into());}
        let request:Validation=serde_json::from_slice(&read(Path::new(&path),2*1024*1024)?)?;
        let text=String::from_utf8(read(&request.configuration,1024*1024)?)?;
        return output(&configuration::validate_configuration(&text,request.environment,&request.database)?);
    }
    #[cfg(target_os="linux")]
    {
        if command=="identity" {if args.next().is_some(){return Err("unexpected argument".into());}return output(&driver::identity()?);}
        if command!="run" {return Err("unknown observer command".into());}
        let path=args.next().ok_or("missing observer configuration")?;
        if args.next().is_some(){return Err("unexpected argument".into());}
        let config=serde_json::from_slice(&read(Path::new(&path),65536)?)?;
        let token=std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        // SAFETY: `stop` has the `extern "C" fn(c_int)` signature `signal` requires and lives for the whole program.
        // It only stores to a static lock-free atomic, which is async-signal-safe.
        unsafe {libc::signal(libc::SIGTERM,stop as libc::sighandler_t);libc::signal(libc::SIGINT,stop as libc::sighandler_t);}
        let finished=std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let signal_token=token.clone(); let done=finished.clone();let runner=std::thread::current();
        let signals=std::thread::spawn(move||while !done.load(std::sync::atomic::Ordering::Acquire) {
            if STOP.load(std::sync::atomic::Ordering::Acquire) {signal_token.store(true,std::sync::atomic::Ordering::Release);runner.unpark();break;}
            std::thread::park_timeout(std::time::Duration::from_millis(10));
        });
        let result=driver::run(config,token);
        finished.store(true,std::sync::atomic::Ordering::Release);signals.thread().unpark();
        let joined=signals.join().map_err(|_|"signal observer panicked");
        result?; joined?; Ok(())
    }
    #[cfg(not(target_os="linux"))]
    Err("filesystem observation requires Linux /dev/fuse and mount privileges".into())
}

#[cfg(test)]
mod tests;
