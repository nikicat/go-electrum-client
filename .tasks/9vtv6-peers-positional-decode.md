---
status: todo
tags: [refactor, unsmell]
---
# Peers reads its reply by position

## Goal
Peers in electrumx/network.go decodes the server.peers.subscribe body into [][]any and reads it by position with type assertions (peer[0], peer[1], peer[2]).

## Next
Give PeersResult an UnmarshalJSON that decodes the [ip, host, [features]] triple, and decode into []*PeersResult.
