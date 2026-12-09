---
status: todo
tags: [refactor, unsmell]
---
# headersTipChangeNotify takes an unused ctx

## Goal
headersTipChangeNotify in electrumx/network.go takes a context.Context it never uses (named _).

## Next
Drop the parameter and its argument at the call site in listen.
