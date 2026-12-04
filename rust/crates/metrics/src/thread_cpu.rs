use rtdb_observe::ThreadCpuClock;

use crate::ProcessClock;

pub fn install_thread_cpu_clock() {
    rtdb_observe::install_thread_cpu_clock(&ProcessClock);
}

impl ThreadCpuClock for ProcessClock {
    fn thread_cpu_nanos(&self) -> Option<u64> {
        thread_cpu_nanos()
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn thread_cpu_nanos() -> Option<u64> {
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // clock_gettime writes only to the valid, uniquely borrowed timespec.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
    if status != 0 { return None; }
    u64::try_from(time.tv_sec).ok()?.checked_mul(1_000_000_000)?.checked_add(u64::try_from(time.tv_nsec).ok()?)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn thread_cpu_nanos() -> Option<u64> { None }
