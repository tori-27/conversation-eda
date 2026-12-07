# Phase 1 baseline: naive CRUD, measured

Recorded on 2026-12-07 against the Phase 1 code (naive full-object `PUT`, event sent in
the request, type guessed by diffing). This is the "before" for Phase 2. Rerun the same
matrix after a phase with `make baseline LABEL=phase2` and compare with
[results.md](results.md).

Every scenario: 200 conversations, 3 rounds, seed 42, a fresh service instance. In each
round, `writers` agents act on the same conversation at once: GET, change one field,
PUT the full object.

## Headline numbers

|     | Scenario                                 | Diverged              | What breaks                                                  |
| --- | ---------------------------------------- | --------------------- | ------------------------------------------------------------ |
| 01  | 1 writer, no faults (control)            | **0 / 200**           | nothing: the checker invents no problems                     |
| 02  | 2 writers, no faults                     | **161 / 200 (80.5%)** | 333 lost updates in 183 conversations                        |
| 03  | + `RACE_DELAY_MS=50`                     | 150 / 200 (75%)       | the same: the delay adds nothing (see below)                 |
| 04  | `before_commit` + `FAIL_RATE=0.2`        | 174 / 200 (87%)       | **39 phantom creates**, 26 phantom final updates             |
| 05  | `before_commit` + `PUBLISH_JITTER_MS=50` | 158 / 200 (79%)       | **0 out-of-order**: jitter cannot reorder here               |
| 06  | `after_commit` + `PUBLISH_JITTER_MS=50`  | 178 / 200 (89%)       | **72 conversations whose last event is not the final state** |
| 07  | `after_commit` + `FAIL_RATE=0.2`         | 172 / 200 (86%)       | **40 lost creates**, 28 lost final updates, 222 lost events  |

Full tables (every checker reason, service counters, run ids): [results.md](results.md).
Screenshots: [img/](img/). Raw chaos, checker and service output: [logs/](logs/).

## What each number means

The checker reads the whole Kafka topic and the `conversations` table separately and
judges every conversation of the run:

| Checker reason            | Meaning                                                        | Caused by                                                              |
| ------------------------- | -------------------------------------------------------------- | ---------------------------------------------------------------------- |
| `missing-row`             | events exist, no row                                           | phantom create (`before_commit` + failure)                             |
| `missing-events`          | row exists, no event at all                                    | lost create (`after_commit` + crash)                                   |
| `final state not last`    | the row's state was published, but another event came after it | phantom update (`before_commit`) or out-of-order send (`after_commit`) |
| `final state unpublished` | no event carries the row's state                               | lost event (`after_commit` + crash)                                    |
| `typed-divergence`        | a consumer that applies events by type ends != row             | lost updates + guessed event types                                     |

Evidence in the event log, counted per event:

- **lost updates**: an event put back a value the previous event had just changed.
  This happens either through a stale read inside the service, or through a stale full
  body from the client (GET, someone else's PUT, then our PUT). The count is a lower
  bound, because two writers changing the _same_ field cannot be told apart from a
  normal change.
- **out of order**: an event sits before the event it was computed from.
- **broken chain**: an event's `before` is not the previous event's `after`. This is
  the same number as the service's "stale reads" probe.

## Findings

1. **Concurrency alone corrupts 80% of conversations.** Scenario 02 has no fault
   injection at all. Two agents GET the same state and both PUT a full object. The second
   PUT silently reverts the first agent's field: 333 lost updates. The event type is
   guessed from the diff, so a consumer applying events by type drifts away from the
   database (`typed-divergence` 161).
2. **`RACE_DELAY_MS` does not matter** (02 ≈ 03). The window that loses data is on the
   client, between GET and PUT, not inside the service. Phase 2's optimistic lock has to
   cover the whole round trip (a version sent with the PUT, a 409 on mismatch), not just
   the server's SELECT/UPDATE.
3. **`before_commit` produces phantoms.** The service sent 237 events whose transaction
   rolled back. The checker independently found 39 conversations that exist only in
   Kafka, plus 26 whose last event describes a change that never happened.
4. **`before_commit` hides the ordering bug** (05: 0 out-of-order, 0 "final state not
   last"). The row lock is held from `SELECT ... FOR UPDATE` through the send, so the
   jitter only slows things down. That is why we never saw reordering by hand.
5. **`after_commit` shows it** (06). The lock is released at `COMMIT`, before the send. A
   later commit with a shorter jitter reaches Kafka first. In 72 conversations the final
   database state was published, but an older one landed after it, so a consumer keeps
   the older one. Example:

   ```
   events:      Opened → Updated → Requeued → Waiting → Waiting → Reopened → Assigned
   postgres:    OPEN    / no agent / billing   (Reopened committed last)
   last event:  WAITING / a4       / billing   (Assigned was published last)
   ```

   The direct "out of order" count is only 1: most reordered pairs were computed from
   the same stale state, so there is no cause-to-effect link to detect.
   `final state not last` is the reliable signal here, because 06 has no failures, so no
   phantoms either.

6. **`after_commit` turns phantoms into lost events** (07). There are 0 rollbacks and 0
   phantoms, but 222 committed changes never reached Kafka. The client got HTTP 500 for
   a change that _is_ in the database. The checker sees 40 conversations with no events
   at all, and 28 whose final state was never published. Lost intermediate updates are
   invisible to it once a later event covers them, so the service counter (222) is the
   full number. "Opened sent 160 vs creates committed 200" on the dashboard is the same
   bug.

Moving the send from one side of `COMMIT` to the other only trades phantoms for lost
events, and adds reordering. Neither order is correct. The outbox (Phase 3) is the fix.

## Targets for later phases

| Metric (scenario)                 | Phase 1 | Phase 2 target (optimistic locking)         | Phase 3 target (outbox)             |
| --------------------------------- | ------- | ------------------------------------------- | ----------------------------------- |
| lost updates (02)                 | 333     | **0**, the losers get 409                   | 0                                   |
| typed-divergence (02)             | 161     | 0 if event types come from intent, not diff | 0                                   |
| phantom creates / updates (04)    | 39 / 26 | unchanged                                   | **0**                               |
| lost creates / final updates (07) | 40 / 28 | unchanged                                   | **0**                               |
| final state not last (06)         | 72      | unchanged                                   | **0** (relay sends in commit order) |

## Reproduce

```bash
make up && make topic-create && make obs-up
make baseline LABEL=phase1      # about 3 minutes; your make dev on :3000 is not touched
ONLY=06 make baseline LABEL=tmp # one scenario
```

Seed 42 fixes every random choice (which field, which value). Thread timing still varies,
so a rerun lands within a few percent of these numbers, not on them exactly.
