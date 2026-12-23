//! Keeps the memory of this process out of core dumps. Each binary that holds rows, keys or credentials calls [`disable`]
//! right after it installs the panic hook, before it starts a thread or reads an argument. The embedded engine calls it
//! in the process that opens it, before it opens a database.

/// Turns off core dumps for this process: `RLIMIT_CORE` to zero on Unix, and on Linux `PR_SET_DUMPABLE` to zero, which also
/// keeps other processes of the same user from attaching to it or reading its memory. No other platform has such a
/// setting, and nothing changes there.
///
/// Root, `CAP_SYS_PTRACE`, the kernel, the hypervisor and physical access can still read the memory.
#[allow(unsafe_code)]
pub fn disable() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let none = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: `none` is a valid rlimit for the duration of the call.
        if unsafe { libc::setrlimit(libc::RLIMIT_CORE, &none) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    #[cfg(target_os = "linux")]
    {
        let zero: libc::c_ulong = 0;
        // SAFETY: `PR_SET_DUMPABLE` takes its flag by value and touches no memory of ours.
        if unsafe { libc::prctl(libc::PR_SET_DUMPABLE, zero, zero, zero, zero) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(all(test, unix))]
#[allow(unsafe_code)]
mod tests {
    #[test]
    fn a_process_that_disabled_core_dumps_leaves_none() {
        super::disable().unwrap();
        let mut limit = libc::rlimit { rlim_cur: 1, rlim_max: 1 };
        // SAFETY: `limit` is a valid writable rlimit for the duration of the call.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_CORE, &mut limit) }, 0);
        assert_eq!((limit.rlim_cur, limit.rlim_max), (0, 0));
        #[cfg(target_os = "linux")]
        {
            let zero: libc::c_ulong = 0;
            // SAFETY: `PR_GET_DUMPABLE` only reads an attribute of this process.
            assert_eq!(unsafe { libc::prctl(libc::PR_GET_DUMPABLE, zero, zero, zero, zero) }, 0);
        }
    }
}
