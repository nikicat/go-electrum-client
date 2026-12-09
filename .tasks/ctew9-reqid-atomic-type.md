---
status: todo
tags: [refactor, unsmell]
---
# ServerConn.reqID is a plain uint64 used atomically

## Goal
ServerConn.reqID in electrumx/network.go is a uint64 kept atomic only by atomic.AddUint64 at its one use; a plain read would race.

## Next
Make it atomic.Uint64, and have nextID return sc.reqID.Add(1).
