# Roadmap

This is the canonical list of milestones and tasks, in the order they are meant to be worked.
It replaces the "original design document" earlier docs refer to, which is no longer available.
Tasks M0–M10 come from that document (via the issue tracker); tasks marked _(2026-12-22)_ were
defined on that date to fill the gaps it left.

Keep this file in sync with the GitHub milestones and issues: when a task is added, reordered, or
closed, update it here in the same PR.

The short version: correct local semantics → efficient local runtime → reliable lifecycle →
persistence → transport → remote actors → cluster → security → production hardening → ecosystem.

## Done

| Milestone | Scope |
|---|---|
| M0 — Foundation | Build tooling, CI, ADR process, ADR-000 trust boundary |
| M1 — Minimal Actor Runtime | Actor, ActorRef, ActorSystem, Mailbox, dispatcher, testkit, examples |
| M2 — Ordering & Memory Model | ADR-003, ADR-004, ADR-005 |
| M3 — Benchmarks & Performance | JMH suite, ADR-006, ADR-007 |
| M4 — Supervision | ADR-008 supervision strategies and hierarchies |
| M5 — Ask Pattern | ADR-015 `ask()` |

## Remaining, in order

Order within a milestone is the intended order of work; where a dependency crosses milestones it
is noted.

### M6 — Persistence (in progress)

1. #47, #49, #52 — journal lifecycle bugs (PR #53)
2. #48 — replay re-journals messages sent during recovery
3. #51 — mid-file journal corruption silently truncated
4. #50 — append doesn't fsync; Javadoc overstates ADR-016 (may need an ADR)
5. #43 — TASK-602: state snapshotting
6. Close out M6; bump the README's stated milestone

### M7 — Transport

7. #54 — TASK-701: ADR for transport design _(2026-12-22)_
8. #23 — TASK-704: TCP transport
9. #55 — TASK-702: wire protocol — framing, version handshake, heartbeats _(2026-12-22)_
10. #56 — TASK-703: connection lifecycle — reconnect, in-flight messages (needs ADR) _(2026-12-22)_
11. #57 — TASK-705: cross-node backpressure (needs ADR engaging ADR-007) _(2026-12-22)_

TASK-706 (#24, the multi-JVM integration suite) belongs to M7 but is blocked by TASK-802, so it is
listed under M8.

### M8 — Remote Actors

12. #44 — TASK-801: message serialization (needs ADR)
13. #45 — TASK-802: location-transparent `RemoteActorRef` and addressing
14. #24 — TASK-706: real multi-JVM integration test suite (M7; blocked by TASK-802)

### M9 — Cluster

15. #58 — TASK-901: ADR for cluster design _(2026-12-22)_
16. #25 — TASK-902: cluster membership
17. #59 — TASK-903: failure detector and unreachable-node handling _(2026-12-22)_
18. #60 — TASK-904: split-brain policy (needs ADR) _(2026-12-22)_

### M10 — Trust Boundary & Security

19. #26 — TASK-1007: node authentication, encryption, authorization; retires ADR-000

### M11 — Production Hardening _(2026-12-22)_

20. #61 — TASK-1101: runtime metrics with a pluggable reporter
21. #62 — TASK-1102: actor-tree inspection API
22. #63 — TASK-1103: graceful shutdown and clean cluster leave
23. #64 — TASK-1104: chaos and soak tests in CI
24. #65 — TASK-1105: align javadoc with ADR-004 terminology
25. #66 — TASK-1106: stable 1.0 API, versioning policy, compatibility check

### M12 — Ecosystem _(2026-12-22)_

26. #67 — TASK-1201: pluggable journal and transport backends
27. #68 — TASK-1202: user guide and cookbook
28. #69 — TASK-1203: real multi-node example application
29. #70 — TASK-1204: optional DI integration module
30. #71 — TASK-1205: publish to Maven Central and release 1.0

Project is complete when M12 closes.
