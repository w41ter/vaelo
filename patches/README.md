# tokio LIFO patch

`tokio-lifo.patch` targets tokio 1.53.x (`patch -p1` from the tokio crate root).

Stock tokio puts every task scheduled from a worker (spawn and wake) into a
non-stealable LIFO slot. The patch inverts the default: only tasks scheduled
through the new APIs may use the slot; everything else goes to the stealable
local queue.

- `tokio::task::spawn_continuation(fut)`: spawn into the LIFO slot (vaelo does not use it: successor readers are plain `spawn`).
- `tokio::task::wake_lifo(waker)`: wake the task into the LIFO slot.

The existing `MAX_LIFO_POLLS_PER_TICK` cap still applies.

## Using it in this workspace

```sh
cargo check -p vaelo-perf --features patched-tokio --locked
```

The root `Cargo.toml` redirects the crates.io dependency to the pinned
`w41ter/tokio` commit that contains this patch. The fork is based on Tokio
1.54.x and keeps the patch history separate from this repository.

The perf verification entry point enables the feature automatically:

```sh
cargo xtask perf run --suite quick --offline
```

Other binaries can opt into `patched-tokio` through their dependency features.
Without the feature vaelo falls back to `Waker::wake`, which is correct but
keeps stock LIFO behavior.
