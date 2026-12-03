# W3 canonical-storage-refresh

- SHA: `0626710fe8bbf3db9063d3acea35dab72b8875da`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 47.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-storage --features=remote --lib reclaim::` (rust): exit 0
  - Tests passed: 20
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-adapter -p rtdb-maintenance -p rtdb-store -p rtdb-keystore-file --features=` (rust): exit 0

Result: PASS

## Exact candidate

The combined storage gate used the owner patch set whose 29 file hashes follow.
Its W3 revision was `0626710fe8`, with W7 and W3-storage's authored canonical patches applied in the worktree.
The clean composed index on `79328fca02` was `c18b27967a529da007a12ce9edf98cd8ac3db393`.
All changed source bytes, `Cargo.lock` and the workspace manifest match between those two views.
The changed temporal dependency since the preview base needs the final affected check.
10e6cc98b448f53e2652812a7b4b32c7ee5c1d482bcae6a6fe6ddbfbc959dca1  dev/doc/gc.allium
a93d9c159ec83bbbbaee8da788609481475048f472d84212064f122820c7e295  rust/crates/crypt/src/aad.rs
d9d9e728fd54736ac2c5631aa295a3a02f36d0e6ecae8644eb486fc4f02b5beb  rust/crates/crypt/src/envelope.rs
a7404312d4fe5037d1d7ed318adf6fbe96ba926f3220dbb5c33010432dc63237  rust/crates/crypt/src/framed_key.rs
8bf95ba4463d8b3ae3cd4b4aa0e40ae447332f6eb76bbdecbf820c08947619d8  rust/crates/crypt/src/key_table.rs
1c1e3b340a2e4db51ce073397a4f1100be4f1084ad2e882404b1959e997af887  rust/crates/crypt/src/lib.rs
1d3d3a19184c785c481904b74fcf5f4072243e0f0c91933fa857f84212204f4a  rust/crates/crypt/src/service.rs
ba18c859cf16f7b1e9a4c1b81e30b75f7b2be8217e314b497bb2c98b7e67bde7  rust/crates/keystore-file/src/provider.rs
4e73dc66b5216572976822ca2758d894830db5c24f2e2ef34aabc20cd71ed025  rust/crates/keystore-file/src/slot.rs
c63e27b0cbb7e569a85c209c1c5e91a1f68939aeba04e34e9ffc9a64bc305f43  rust/crates/maintenance/src/allocation.rs
6a60a6e69f767c9e911649d7093aaad042157bb7c65e0cb6abcfcf5b0e592026  rust/crates/maintenance/src/gc.rs
a9f253f81d745ef9b06790c7b8010a6810f379b99393cdb64dc79d37b6eb779b  rust/crates/reclaim/src/classify.rs
8100e340da5294b1e48d8684d23bbed7bb3715d06a33663e173820811935cecb  rust/crates/reclaim/src/edges.rs
4a0a64c36deac6b58bc4e59d90772b24940dc6d18e1cb0e17d59be75f074d62f  rust/crates/reclaim/src/erase.rs
2f8c5f8dd9caa107cf6eabea0a6939d3c02ead59be1e841a6f9256647d228582  rust/crates/reclaim/src/grant.rs
74b1a8c3742620494ec9e62b733941f080ecac9c25076d4edab602d19ab20d22  rust/crates/reclaim/src/graph.rs
0e061505f5baa14cbb42b4d5c111d5e57341c5afa59602ce7ba97ea788a7f1d9  rust/crates/reclaim/src/image.rs
74079da0a903832db70408181280a8d2dd63b41fbde9101a998fc25fbd9fb9cf  rust/crates/reclaim/src/name.rs
47117b56a28be133e333e5e4481b67e182cc99774dd50afe57ca9f92c10916fa  rust/crates/reclaim/src/state.rs
4da58b3a2e89173d7cd2f7abfd7bc16e8009d89a49381beb7995ebec5706e962  rust/crates/reclaim/src/step.rs
4c6a4b9ec4ff8e7ee13c87e714407a1d344949ba6a1c6bf3e8e4610a798fc424  rust/crates/reclaim/tests/kernel.rs
64e715ac684d23856e1053dbdf382b8a599da62a4d73b6278599d5e1530fdd00  rust/crates/storage/src/reclaim/allocate.rs
7dbfe89ddfb490d6841a608919bc0a392d181477ed5f578fc1e4b67037237423  rust/crates/storage/src/reclaim/erase.rs
5ab3231aebf0bff6e3ed4f55c2c3d62015349c0b54c734a68924029104f0afe9  rust/crates/storage/src/reclaim/image.rs
4b5243830083c79639b443de9dcf302c3239dc8140378d2c83980e3ccbc537bd  rust/crates/storage/src/reclaim/ledger/authenticated.rs
ac92a8a5fb7f00da619c7284688f4617d2329a629da2ecc8c90255aece498929  rust/crates/storage/src/reclaim/names.rs
b7ceba67748ff404a2ec7d13629ec570f81b274a94242aff8161b4634e883b39  rust/crates/storage/src/reclaim/trace.rs
90d86f82115165c3f3f99e0a0bcad32c17d866cdce12010f7ff6ef3d02d1b1ac  verification/verus/envelope/area.json
cd869cc8285ab864732dc894a2b9b05e39d88f4caa62490171200e2a3a37e5d0  verification/verus/envelope/proof.rs
