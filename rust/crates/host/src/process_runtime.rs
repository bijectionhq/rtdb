use std::io;

/// A worker reserves enough stack for the configurable SQL and Arrow operator nesting.
pub const WORKER_STACK_BYTES: usize = 16 << 20;

/// Removes the temporary directories that dead RTDB processes of this machine left. Their files are sealed under keys
/// that died with them, so a failure costs only space and does not stop the start.
pub fn remove_abandoned_files() {
    match rtdb_scratch::LocalDirectory::sweep(&std::env::temp_dir()) {
        Ok(0) => {}
        Ok(directories) => tracing::info!(directories, "Removed temporary directories that an earlier process left"),
        Err(error) => tracing::warn!(kind = ?error.kind(), "Could not remove a temporary directory that an earlier process left"),
    }
}

/// Prints where a panic happened and its text only if the program holds that text as a constant. Every other panic is
/// formatted from what the process held: an unwrapped refusal quotes a statement and a slice error quotes a cell, and
/// the process's log outlives their erasure.
pub fn withhold_panic_values() {
    std::panic::set_hook(Box::new(|panic| {
        use std::io::Write;
        let thread = std::thread::current();
        let _ = match panic.location() {
            Some(at) => writeln!(io::stderr(), "thread '{}' panicked at {at}: {}\n{}", thread.name().unwrap_or("unnamed"),
                constant_panic_text(panic.payload()), std::backtrace::Backtrace::capture()),
            None => writeln!(io::stderr(), "thread '{}' panicked: {}", thread.name().unwrap_or("unnamed"), constant_panic_text(panic.payload())),
        };
    }));
}

fn constant_panic_text(payload: &dyn std::any::Any) -> &'static str {
    payload.downcast_ref::<&'static str>().copied().unwrap_or("the text is withheld because it can quote data")
}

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
    fn a_panic_prints_no_text_that_was_formatted_from_a_value() {
        let secret = std::hint::black_box("4111 1111");
        let formatted = std::panic::catch_unwind(|| panic!("cell {secret}")).unwrap_err();
        assert!(!constant_panic_text(formatted.as_ref()).contains("4111"));
        let refused = std::panic::catch_unwind(|| Err::<(), _>(secret).unwrap()).unwrap_err();
        assert!(!constant_panic_text(refused.as_ref()).contains("4111"));
        let constant = std::panic::catch_unwind(|| panic!("a closed queue")).unwrap_err();
        assert_eq!(constant_panic_text(constant.as_ref()), "a closed queue");
    }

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
