Part of the [workflow-outcome-check](<https://github.com/xka0085-byte/workflow-outcome-check>) family — artifact checks before a run, destination checks after one.

# n8n + Google Sheets: partial-batch recovery, with an explicit held-timeout control

**Public-post-ready example, synthetic orders only.** It is a reproducible demonstration, not a production exactly-once guarantee. The editable [two-tab workbook](<fixtures/Orders-Ledger-template.xlsx>) can be uploaded to Google Drive and opened as a Google Sheet, or use the corresponding `Orders.csv` and `Ledger.csv` header templates. The n8n workflow and local kill/resume script are separate execution surfaces: the script emulates the Sheets two-tab contract with a durable local store so the failure window is repeatable without Google credentials.

## Attribution and scope

Gareth's [n8n discussion](https://community.n8n.io/t/332051) confirms three synthetic records, exactly one row each after recovery, a destination check that distinguishes missing B from a lost acknowledgement, proof that the original worker can no longer write before B is retried, and comparison from the same snapshot with before/after rows, duplicates, omissions, recovery time and manual steps ([#11](https://community.n8n.io/t/332051/11), [#13](https://community.n8n.io/t/332051/13), [#16](https://community.n8n.io/t/332051/16)).

**The exact Orders+Ledger double-tab layout, kill-before-ledger-update window, and held-timeout negative control are this task's proposed runnable design**, not wording Gareth used in those posts. They test how the confirmed destination/worker checks behave under two ambiguous intervals. This example does not call AgentLink or claim a head-to-head comparison.

## Spreadsheet schema

Use one fresh synthetic sheet per demo with two tabs, spelled exactly. The workbook/CSV files have an empty `Orders` tab and three seeded `Ledger` intents (`order-1` and `order-2` PREPARED; `order-3` IN_FLIGHT to represent an already-held first request). Orders rows appear only after an actual run:

| Tab | Column headers | Meaning |
|---|---|---|
| `Orders` | `order_id`, `amount`, `operation_key`, `attempt_id`, `written_at` | Destination rows; `order_id` is the logical lookup key and `operation_key` is the stable business-operation key. |
| `Ledger` | `order_id`, `state`, `last_attempt`, `operation_key`, `updated_at` | Recovery intent and decision journal. `state`: `PREPARED`, `IN_FLIGHT`, `COMMITTED`, `NEEDS_REVIEW`. |

Start with empty Orders and the three pre-seeded Ledger rows. Use order IDs `order-1`,`order-2`,`order-3` and `operation_key` values `create:order-1`, `create:order-2`, `create:order-3`. The `last_attempt` value identifies the dispatch attempt for observation and is **not** the idempotency key. A spreadsheet tab is not a uniqueness constraint or transaction coordinator. Restrict to one worker for the posted demo; real concurrent workers need destination-enforced uniqueness/atomic claims or external locking. Never infer "safe to retry" solely from an empty read-back.

## n8n workflow

The importable workflow lives in `workflows/`. Duplicate it only into a sandbox. It reads the `Ledger` row by `order_id`, routes `COMMITTED` to skip and `IN_FLIGHT`/`NEEDS_REVIEW` to verification instead of blind dispatch. In the dispatch branch it appends to Orders, can conditionally throw after append to reproduce the gap before ledger update, reads Orders back by `order_id` to assert the expected row count, then marks Ledger `COMMITTED`. The recovery path re-reads **both tabs** before deciding: one matching Orders row may be reconciled into COMMITTED; an empty lookup with an in-flight request remains `NEEDS_REVIEW` until the first request settles. If status is truly `PREPARED` and there is independent proof no request was dispatched, a fresh append may progress.

> Run the local script first; then import the workflow and wire Google Sheets OAuth plus the spreadsheet ID yourself. It requires a real n8n instance and Google account to execute its native Sheets nodes; the offline test below does not claim those credentials or a live Google-backed execution. Inspect the workflow's node configuration and the [workflow notes](<workflow-notes.md>) for the exact transitions before using it.

## Deterministic kill/resume demo

```powershell
python -B scripts/kill_resume.py --db demo-output/sheets.sqlite3 --json-out demo-output/measurements.json
python -B -m unittest discover -s tests -p 'test_kill_resume.py' -v
```

The script uses separate worker processes where noted and persists the local Orders/Ledger equivalent between them. It records the controlled BEFORE/AFTER windows, dispatch attempts, final row counts, ledger states, measured `recovery_ms` (the sum of read-back calls for order-3; **excludes** the held wait), and `manual_steps` (0 in the automated local fixture). See `demo-output/measurements.json` after running it. The controlled failure points are:

1. **Order 1 normal:** one append, read-back one row, ledger COMMITTED. In the n8n import, use the `PREPARED` seed row and send `{"order_id":"order-1","amount":100}`.
2. **Order 2 kill after append, before ledger update:** first worker writes an Orders row, then stops before acknowledging Ledger. The restarted worker reads the destination first. It observes one row, updates Ledger to COMMITTED and skips another append. Expected final: Orders=1, Ledger=COMMITTED, extra dispatches=0. In the n8n import, `{"order_id":"order-2","amount":100,"test_failure_stage":"after_orders_append_before_ledger_update"}` triggers a deliberate Code-node throw after append; only after independently confirming the original execution is terminated, send `{"order_id":"order-2","amount":100,"original_writer_confirmed_dead":true}` to reconcile without another append. That flag is a supplied operator assertion, not a verified worker-liveness check.
3. **Order 3 held timeout:** first request has been sent but is held before commit. Recovery reads Orders=0 while Ledger=IN_FLIGHT; this is ambiguous, **not** proof that the original request cannot later write. Mark/keep NEEDS_REVIEW in the offline script; assert zero extra dispatches. Release the first request once, then reconcile from a real row. Expected final: Orders=1, Ledger=COMMITTED, extra dispatches=0. In the n8n import, the Ledger seed row is already IN_FLIGHT; sending `{"order_id":"order-3","amount":100}` must return UNRESOLVED without append. The actual held in-flight worker is created and released by the offline script, not by that n8n JSON. If the original worker were verifiably dead before sending, it would be the separate `PREPARED` control rather than this case.

The final report always prints one line for **each** order ID with both the destination row count and Ledger state/last_attempt side by side. It also prints the before/after snapshots so a result is not inferred from an HTTP 200 or an n8n success status alone.

### Offline run: final observed shape

| order_id | Orders rows | Ledger state | `last_attempt` | Recovery action |
|---:|---:|---|---|---|
| `order-1` | 1 | COMMITTED | 1 | normal |
| `order-2` | 1 | COMMITTED | 1 | read-back and skip additional append |
| `order-3` | 1 | COMMITTED | 1 | held request finished; no retry dispatch |

These are the **observed final counts from the local synthetic run** in `demo-output/measurements-final.json`, not live Google Sheets results. Counts of transport dispatch attempts are not counts of committed business effects.

### v0.1.1 recovery read-back guard

`recover()` promotes a destination row to `COMMITTED` only when **exactly one** row exists for that `order_id` and that row's amount, stable `operation_key`, and `attempt_id` match the original Ledger intent. Otherwise it returns `NEEDS_REVIEW_CONTENT_MISMATCH`, persists `Ledger.state=NEEDS_REVIEW`, and makes **zero** extra dispatches. Three negative controls assert that each of these cases stays in NEEDS_REVIEW, including after a second recovery call: two matching rows; one row with amount `200` when the durable fixture expectation is `100`; one row with a different attempt ID. For real data, obtain the expected amount from the durable original order rather than a retry request. Run all six local kill-resume tests with the command above.

### v0.1.2 first append read-back guard

The n8n `Count Orders read-back` node now verifies the append's **own attempt identity** as well as `operation_key` and amount before the `Exactly one matching row?` route. `tests/test_workflow_readback.py` executes that exact Code-node JavaScript with simulated node input and traces the actual JSON graph branch: duplicate rows, wrong amount, and wrong attempt ID each fail verification and route to `Mark Ledger NEEDS_REVIEW`; one correct row routes to `Mark Ledger COMMITTED`. These are **offline Code-node/graph tests**, not a Google-authorized Sheets run. Run `python -B -m unittest discover -s tests -p 'test_*.py' -v` to run both suites.

## Claims and non-goals

- **Destination rows are the result, ledger records the decision; neither alone proves the other.** A lost response can follow a successful append. A timeout with the first request still alive can be followed by a later commit.
- Google Sheets APIs do not provide this example with an atomic uniqueness guarantee on `order_id`; simultaneous writers may still duplicate. For true concurrency/exactly-once claims use a destination with a unique key or an atomic claim/transaction.
- The local script is a synthetic policy fixture. The workflow JSON was successfully imported into an isolated n8n 2.50.6 CLI instance, but its Google Sheets/OAuth node execution must still be verified separately with an actual sheet. Do not present local results as a live Google Sheets or n8n end-to-end run.
- This demo is intended as source material for a public community post. No account data, spreadsheet IDs, OAuth tokens or real orders are part of the deliverable. Publishing the post is a separate action.
