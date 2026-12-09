---
status: todo
tags: [refactor, unsmell]
---
# ConnectServer's doc narrates shutdown and has no error contract

## Goal
The ConnectServer doc in electrumx/network.go opens with its own name, runs six lines, narrates shutdown (cancel, Shutdown, Done) and the caller's reconnection policy, and has no "Errors when" sentence.

## Next
"Returns a connection to the electrum server at addr, with its protocol version negotiated. Errors when the dial, the TLS handshake or the version negotiation fails." The shutdown contract stays on Shutdown and Done.
