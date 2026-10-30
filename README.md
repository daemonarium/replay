# @daemonarium/replay

Headless replay of a recorder / debug-store dump. No kernel, no UI.

Moved out of `module-debugger/src/replay/` so `trace-printer` and the
module-debugger can share one runtime.

## Entry points

| Import | Use |
|--------|-----|
| `@daemonarium/replay` | Node. Includes `loadSessionDir` (`node:fs`). |
| `@daemonarium/replay/browser` | Browser / Vite. Same API without `loadSessionDir`. |

`loadWaosrecTypeRegistry` stays in module-debugger. It fetches the Vite
asset `fixtures/waosrec.rpc_description.bin`. `recordingHash` stays there
too — it is UI hash state, not replay.

## What it runs

`ReplayRuntime` restores the snapshot, walks monitor frames, applies
stimulus, and asserts recorded Copy OUT bytes. A mismatch throws
`ReplayError`.
