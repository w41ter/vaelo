# tokio LIFO patch

`tokio-lifo.patch` targets tokio 1.53.x (`patch -p1` from the tokio crate root).

Stock tokio puts every task scheduled from a worker (spawn and wake) into a
non-stealable LIFO slot. The patch inverts the default: only tasks scheduled
through the new APIs may use the slot; everything else goes to the stealable
local queue.

- `tokio::task::spawn_continuation(fut)`: spawn into the LIFO slot (vaelo does not use it: successor readers are plain `spawn`).
- `tokio::task::wake_lifo(waker)`: wake the task into the LIFO slot.

The existing `MAX_LIFO_POLLS_PER_TICK` cap still applies.

## Using it in a binary

```sh
cp -R ~/.cargo/registry/src/*/tokio-1.53.1 vendor/tokio
patch -p1 -d vendor/tokio < patches/tokio-lifo.patch
```

```toml
# binary workspace Cargo.toml
[patch.crates-io]
tokio = { path = "vendor/tokio" }

[dependencies]
vaelo = { ..., features = ["patched-tokio"] }
```

Enable `patched-tokio` only together with the patch. Without the feature vaelo
falls back to `Waker::wake`, which is correct but keeps stock
LIFO behavior.
