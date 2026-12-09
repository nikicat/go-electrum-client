---
status: todo
tags: [refactor, unsmell]
---
# ConnectServer holds the DebugLogger default

## Goal
ConnectServer in electrumx/network.go picks disabledPrinter when ConnectOpts.DebugLogger is nil, inline between its steps. It is a rule about ConnectOpts, like the dial choice that ConnectOpts.dialer() now owns.

## Next
An unexported ConnectOpts.logger() beside dialer(), used when ServerConn is built.
