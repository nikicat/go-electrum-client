---
status: todo
tags: [refactor, unsmell]
---
# A comment gives a stale read-buffer size

## Goal
The comment in scripthashStatusNotify (electrumx/network.go, near the blocked notify send) says a wedged listen goroutine pins "its ~2.5MB read buffer". readBufferSize is 64 KiB since 65015e1, so the figure is false, and the comment runs four lines.

## Next
Rewrite it without a size, in at most three lines: a blocked send is released only by a reader, and without the ctx case a subscribed connection that nobody reads wedges listen after Shutdown.
