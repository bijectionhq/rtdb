# RTDB per-core I/O shell

`rtdb_uring_shell` lets a storage engine submit file operations and advance
from completions on one worker thread. The application chooses thread placement,
opens files and owns the event loop. Construct a ring on each worker. The ring
is neither `Send` nor `Sync`. It has no shared queue, background worker, or wall clock.

## Owning buffers and completions

Create a `FixedBufferSlab` once. The slab rounds its stride up to 4096 bytes
and keeps each buffer's requested length. Addresses stay fixed. Acquiring
and returning a lease each cost O(1). A lease identifies a slab, slot and
generation. A released or foreign lease fails validation, even after slot
reuse. Buffers retain their contents across checkouts. Initialize the bytes
you write and consume only the number of bytes reported by a read.

Both backends implement `CompletionBackend` and give access to their registered
slab through `AsMut<FixedBufferSlab>`. Use `lease.at(0)` as the first buffer
window. After a short transfer, advance both the window and file offset by the
completed count and reduce the requested length.

- `submit_batch` accepts a prefix bounded by the available queue depth. Keep
  the suffix for a later poll. Use distinct `user_data` values for live requests.
- Each accepted entry produces one completion, including validation failures.
  A valid transfer holds the entire buffer until its own completion is reaped.
  Concurrent use or release returns `SlabError::InFlight`.
- Preallocate the output vector with `Vec::with_capacity(depth)`. Polling appends
  up to its spare capacity. Drain or clear it before reuse. A minimum of zero
  polls without waiting. A positive minimum waits up to the number of outstanding
  entries that fit.
- Wait for all writes to finish before submitting a durability barrier. A short
  write still has work left. A successful `Fsync` or `Nop` returns zero.

The slab, queues, simulated file capacity and WAL scratch space are allocated
during construction. The steady-state paths reuse them. Callbacks own any
allocations needed to retain a payload beyond the callback.

## Backends

`PosixRingBackend` takes a fixed vector of files opened without `O_APPEND`.
It performs synchronous positional I/O at submission using Unix `FileExt`
and `File::sync_all`. Submission can block the owning thread. The caller
handles file creation and directory durability.

On Linux, `os_backend::linux` provides `open_direct`, registration iovecs
ordered by buffer ID, and the standard 64-byte SQE and 16-byte CQE layouts
from the [Linux UAPI](https://github.com/torvalds/linux/blob/v6.12/include/uapi/linux/io_uring.h).
`FixedSqe::prepare` checks page alignment of address, offset and length.
Direct I/O also depends on the device and filesystem. A short transfer that
breaks alignment needs a device-specific retry strategy. The live backend
uses POSIX calls. The layout helpers perform no OS memory registration,
ring mapping or `io_uring_enter` syscall.

`SimIoRingBackend` accepts a seed and bounded file slots. It executes operations
in acceptance order. Each poll advances a logical tick and a waiting poll
can advance to the requested completion. Jitter delays delivery and
`reverse_completions` reverses equal-time completions. Set `max_read`,
`max_write` and one-shot `eio_after` on `faults` between polls.

Each file has volatile and durable images. An accepted successful sync copies
that file to its durable image, even if delivery of the completion is delayed.
`power_loss(None)` restores all durable images, clears pending completions and
invalidates all leases. Pass a `TornSector` to persist a prefix of one 512-byte
sector first. Sector numbers start at zero. The seed state and fault schedule
survive the restart.

## WAL group commit

Give `CompletionWalDriver` an idle backend and a file slot for its exclusive use.
For example, the following function runs one simulated group to completion.

```rust
use rtdb_uring_shell::{
    CompletionWalDriver, FixedBufferSlab, SimIoRingBackend, WalError, WalEvent, PAGE_SIZE,
};

fn append_pair() -> Result<u64, WalError> {
    let slab = FixedBufferSlab::new(4, PAGE_SIZE)?;
    let device = SimIoRingBackend::new(slab, 2, 1, 16 * PAGE_SIZE, 42)?;
    let mut wal = CompletionWalDriver::new(device, 0)?;
    while !wal.is_ready() {
        wal.poll(1, |_| {})?; // The new simulated file is empty.
    }
    wal.append(&[b"one", b"two"])?;
    let mut durable = 0;
    while !wal.is_ready() {
        wal.poll(1, |event| {
            if let WalEvent::Durable { end, .. } = event {
                durable = end;
            }
        })?;
    }
    Ok(durable)
}
```

One record occupies a 4096-byte page. A 12-byte header holds `BW01`, the
little-endian payload length and the inclusive count of pages remaining in
the group. Payloads up to 4052 bytes are zero-padded. The last 32 bytes hold
SHA-256 over the preceding page's digest followed by this page's header and
padded data. The first page uses an all-zero previous digest.

The first page determines the group size. Recovery reads the rest as a batch,
checks the chain and countdown in file order, then emits borrowed `Recovered`
payloads. Provide at least as many slots as the largest group written.
A short page, invalid checksum or missing group member stops replay at the
group's start. `RecoveryComplete` reports the valid byte count and whether a
tail was discarded. This example treats corruption as a tail boundary. It
does not truncate the file or attempt to repair earlier media damage.

Each poll submits a prefix and reaps completions. The driver retries short
transfers, then issues a separate `Fsync` once every write is complete.
Only its successful completion emits `Durable`. Device errors and zero-byte
writes stop the driver. Reopen and recover before continuing. A complete
group can survive a crash before its callback runs, so callers should handle
replay of such a group. To simulate a crash between polls, take the backend
with `into_backend()`, call `power_loss` and construct a fresh driver.
Taking the backend reaps accepted work and drops unsent requests, including
any unsent barrier.

[Integration cases](tests/uring_shell.rs) cover lease lifetime, backpressure,
seeded schedules, group recovery, torn sectors, error handling, Linux layouts
and a real temporary file reopened through the POSIX backend.
