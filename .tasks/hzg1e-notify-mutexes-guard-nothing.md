---
status: todo
tags: [refactor, unsmell]
---
# The notify mutexes guard nothing shared

## Goal
ServerConn.scripthashNotifyMtx and headersNotifyMtx in electrumx/network.go guard the notify sends and closes, which all run on the listen goroutine; the getters read the channel fields unlocked.

## Next
Delete both mutexes and their Lock/Unlock calls. The field comments keep only that listen owns and closes the channels.
