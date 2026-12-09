---
status: todo
tags: [refactor, unsmell]
---
# ConnectServer takes two adjacent contexts

## Goal
ConnectServer(ctx, dialCtx, …) in electrumx/network.go takes two context.Context values of different lifetimes (the connection's and the connect attempt's), easy to swap. The exported signature is used by btc-relayer.

## Next
Options: one ctx for the connection plus a ConnectOpts.DialTimeout for the connect, or keep both contexts behind a named parameter object. Either breaks the API; update btc-relayer with it.
