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

The loc map (`readTraceLocMap`) is what names each trace point. A coroutine
resume is a separate function there (`play() (resume)` or a linkage name
ending in `.resume`). `TraceLine.functionName` and `TraceLine.column` keep
that point, and the debugger can hide the resume's dispatch switch.

## What it runs

`ReplayRuntime` restores the snapshot, walks monitor frames, applies
stimulus, and asserts recorded Copy OUT bytes. A mismatch throws
`ReplayError`. A wasm trap stops the same way, with `lastError` set, and
keeps the trace of that frame. The UI uses that frame's last source line as
the fault line.
