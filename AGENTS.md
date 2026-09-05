# Agent operating contract

Read `README.md` and `docs/status/current.yaml`, then run `pnpm check` and `git status --short --branch` before implementation.

This repository owns authoritative transport, rooms, persistence, authentication, and server-side adapters. It must not duplicate domain rules or expose complete secret state to clients. Depend on released exact-compatible `@hustcateam/domain` and `@hustcateam/protocol` versions rather than another repository's branch.

Add integration tests for command validation, observer projections, reconnect behavior, and protocol negotiation. Update `docs/status/current.yaml` before handing work to another agent.
