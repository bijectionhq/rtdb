use std::io;

/// A worker reserves enough stack for the configurable SQL and Arrow operator nesting.
pub const WORKER_STACK_BYTES: usize = 16 << 20;

/// What OS memory-hardening protections were enforced for a key-bearing RTDB process (X-6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MemoryHardening {
    /// Core dumps were disabled (`RLIMIT_CORE = 0`); on Linux, `PR_SET_DUMPABLE = 0`
    /// also blocks unprivileged same-UID `ptrace` and `/proc/<pid>/mem` reads.
    Enforced {
        no_core_dumps: bool,
        non_dumpable: bool,
    },
    /// This target platform does not expose the supported OS hardening calls;
    /// core-dump and ptrace exclusion remain external trust.
    UnsupportedPlatform,
}

/// Disables core dumps (`RLIMIT_CORE = 0`) on Unix and clears `PR_SET_DUMPABLE`
/// on Linux before an RTDB serving process loads segment keys or credentials (X-6).
///
/// Privileged root/`CAP_SYS_PTRACE`, kernel/hypervisor compromise, and physical/DMA
/// extraction remain irreducible external trust.
pub fn harden_process_memory() -> io::Result<MemoryHardening> {
    #[cfg(unix)]
    {
        let limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `limit` is a valid `libc::rlimit` pointer for the duration of the call.
        if unsafe { libc::setrlimit(libc::RLIMIT_CORE, &limit) } != 0 {
            return Err(io::Error::last_os_error());
        }
        #[cfg(target_os = "linux")]
        {
            // SAFETY: `PR_SET_DUMPABLE` takes a single boolean argument (`0` = non-dumpable).
            if unsafe {
                libc::prctl(
                    libc::PR_SET_DUMPABLE,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                )
            } != 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(MemoryHardening::Enforced {
                no_core_dumps: true,
                non_dumpable: true,
            })
        }
        #[cfg(not(target_os = "linux"))]
        {
            Ok(MemoryHardening::Enforced {
                no_core_dumps: true,
                non_dumpable: false,
            })
        }
    }
    #[cfg(not(unix))]
    {
        Ok(MemoryHardening::UnsupportedPlatform)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_memory_hardening_disables_core_dumps_and_linux_dumpable() {
        let status = harden_process_memory().unwrap();
        #[cfg(unix)]
        {
            let mut limit = libc::rlimit {
                rlim_cur: 1,
                rlim_max: 1,
            };
            // SAFETY: `limit` is a valid writable `libc::rlimit`.
            assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_CORE, &mut limit) }, 0);
            assert_eq!(limit.rlim_cur, 0);
            assert_eq!(limit.rlim_max, 0);
        }
        #[cfg(target_os = "linux")]
        {
            assert_eq!(
                status,
                MemoryHardening::Enforced {
                    no_core_dumps: true,
                    non_dumpable: true,
                }
            );
            // SAFETY: `PR_GET_DUMPABLE` is a read-only process attribute query.
            let dumpable = unsafe {
                libc::prctl(
                    libc::PR_GET_DUMPABLE,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                )
            };
            assert_eq!(dumpable, 0);
        }
        #[cfg(all(unix, not(target_os = "linux")))]
        {
            assert_eq!(
                status,
                MemoryHardening::Enforced {
                    no_core_dumps: true,
                    non_dumpable: false,
                }
            );
        }
        #[cfg(not(unix))]
        {
            assert_eq!(status, MemoryHardening::UnsupportedPlatform);
        }
    }
}
