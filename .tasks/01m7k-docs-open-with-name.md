---
status: todo
tags: [refactor, unsmell]
---
# 39 docs open with their declaration's name

## Goal
In electrumx/network.go and network_test.go, 39 docs open with their declaration's name (Go's "Name verbs" habit), which reads the identifier back.

## Next
Per doc: keep its design decision or contract fact and drop the restatement, or delete it. Dropping the name alone is only a rewording.
