<p align="center">
  <img src="assets/banner.svg" alt="The Receipts Incident: 460 wrong or duplicate matches, 25 receipts never processed, 31 customers affected, 92 out-of-memory kills" width="100%">
</p>

<p align="center">
  <img alt="Node.js 18+" src="https://img.shields.io/badge/Node.js-18%2B-3c873a">
  <img alt="Tests: 33 passing" src="https://img.shields.io/badge/tests-33%20passing-2ea44f">
  <img alt="Dependencies: none" src="https://img.shields.io/badge/dependencies-none-1f6feb">
  <img alt="Terraform: valid" src="https://img.shields.io/badge/terraform-valid-7b42bc">
</p>

A receipt-matching worker started attaching receipts to the **wrong card transactions**, and left others stuck on
"Processing" for days. This repo follows that incident from the first customer complaint to the root cause, the code
fix, the infrastructure fix, the alerts and the postmortem.

> [!NOTE]
> This is a **simulated** on-call exercise. Customers are anonymised, account IDs are placeholders, and the raw logs
> and data exports are not included.

## Contents

- [What happened](#what-happened)
- [How it broke](#how-it-broke)
- [The fix](#the-fix)
- [Alerts that would have caught it](#alerts-that-would-have-caught-it)
- [Run it](#run-it)
- [Read the investigation](#read-the-investigation)
- [Repo layout](#repo-layout)

## What happened

A release moved OCR (reading the text off a receipt) from an outside service **into the worker itself**. The pods were
never resized for the heavier work, so jobs slowed down, pods ran out of memory, and the queue began handing the same
receipt to two workers.

| What customers saw | What was really going on |
|---|---|
| A receipt on the **wrong transaction**, or on **two** | A slow job was re-sent to a second worker, which saved the next-best transaction |
| A receipt stuck on **"Processing"** | Large PDFs crashed the pod on every attempt, then landed in a queue nobody watched |
| **"No match found"** with the transaction right there | A database error was treated as "there are no candidates" |

Nothing alarmed. Customer Support opened the incident **3 days and 5 hours** after the release went out.

## How it broke

### One receipt, two workers

This sequence comes from the incident logs. The receipt had just one page.

```mermaid
sequenceDiagram
    participant Q as SQS queue
    participant W1 as Worker 1
    participant W2 as Worker 2
    participant DB as Database
    Q->>W1: receipt (attempt 1)
    Note over W1: slow OCR,<br/>takes 342 s
    Note over Q: 300 s timeout<br/>expires
    Q->>W2: same receipt (attempt 2)
    W1->>DB: save the 574.96 transaction (correct)
    W2->>DB: that one is taken, save a 270.05 one (wrong)
    Note over DB: app shows<br/>the latest match
```

The second worker's "already taken" check counted **the receipt's own match** as someone else's. Each wrong save then
took another receipt's transaction, which pushed that receipt onto a wrong one too.

### A receipt that never finishes

```mermaid
flowchart LR
    A[Large PDF] --> B[8 OCR processes<br/>in a 2 GiB pod]
    B --> C[Out of memory:<br/>pod killed]
    C --> D{3rd attempt?}
    D -- no --> E[SQS retries<br/>after 300 s] --> B
    D -- yes --> F[Dead-letter queue]
    F --> G[No alarm,<br/>no status update]
```

### Five root causes

| # | Cause | Evidence |
|:-:|---|---|
| 1 | **The workload grew, the sizing didn't.** One process per *node* CPU: 8 in a 2-CPU pod | OCR went from 10 s to 56 s per page; 92 out-of-memory kills |
| 2 | **The worker assumed each message arrives once.** SQS delivers *at least* once | Re-deliveries came a median of 300.5 s after the first, right at the timeout |
| 3 | **Killed jobs left no trace.** An out-of-memory kill runs no code | All 75 attempts of the 25 stuck receipts ended in a kill |
| 4 | **Errors were read as answers.** A failed lookup became "No match found" | 27 false results, each 4 ms after a database error |
| 5 | **Nothing alarmed.** The only alarm needed 500 waiting messages | The queue never went above 13 |

## The fix

| Problem | What the worker does now | Code |
|---|---|---|
| The same receipt is processed twice | Skips receipts that already have a match; saves only if neither the receipt nor the transaction is taken | [consumer.js](worker/consumer.js), [store.js](worker/store.js) |
| A re-run picks the wrong transaction | Ignores the receipt's own match in the "taken" check | [store.js](worker/store.js) |
| Two receipts race for one transaction | Sends the loser to "Needs review" instead of the runner-up | [consumer.js](worker/consumer.js) |
| 8 processes in a 2-CPU pod | Reads the pod's real CPU and memory limits, and runs 2 | [main.js](worker/main.js) |
| Slow jobs are re-sent | Sends a heartbeat that keeps the message hidden while it works | [consumer.js](worker/consumer.js) |
| A database error becomes "No match found" | Throws, so the queue retries it | [consumer.js](worker/consumer.js) |
| Weak matches are accepted | Sends low scores to review, with a suggestion | [consumer.js](worker/consumer.js) |
| A killed job stays on "Processing" | Writes "Needs review" **before** the last attempt starts | [consumer.js](worker/consumer.js) |
| Too many pages in memory at once | Shares one page budget across the whole pod | [consumer.js](worker/consumer.js), [main.js](worker/main.js) |

All **27 new tests fail on the original code** and pass on the fixed code. The
[Terraform](infra/main.tf) adds larger pods, a 900-second timeout and new alarms.

## Alerts that would have caught it

Each alert was replayed against the incident data. None of them fires before the release.

| 1 December (UTC) | What happened | Alert that would have fired |
|:-:|---|---|
| 08:59 | The release rolls out | |
| 09:05 | First out-of-memory kill | |
| **09:06** | | **Worker containers are restarting** |
| 09:19 | First wrong match saved | |
| **09:20** | | **A receipt was matched more than once** |
| **23:05** | First receipt reaches the dead-letter queue | **The dead-letter queue is not empty** |

> [!IMPORTANT]
> With the first alert and a 15-minute rollback, **1 receipt would have been damaged instead of 485**.

## Run it

You need Node.js 18 or later. There is nothing to install.

```bash
npm test        # 33 tests: 6 original, 27 new
npm run demo    # a short local run on an in-memory queue
```

## Read the investigation

| | Document | The question it answers |
|:-:|---|---|
| 1 | [Triage](docs/1-triage.md) | How bad is it, and when did it start? |
| 2 | [Wrong matches](docs/2-wrong-matches.md) | Why did receipts land on the wrong transaction? |
| 3 | [Vanished receipts](docs/3-vanished-receipts.md) | Why were some never processed? |
| 4 | [Infrastructure](docs/4-infrastructure.md) | What changed in Terraform, and what could go wrong? |
| 5 | [Alerts](docs/5-alerts.md) | What should page someone, and what do they do first? |
| 6 | [Postmortem](docs/6-postmortem.md) | What did we learn, and what happens next? |

Short on time? Read the [postmortem](docs/6-postmortem.md).

## Repo layout

```text
worker/        the fixed receipt worker (Node.js, no dependencies)
tests/         33 tests; the new ones reproduce the incident's failures
infra/         Terraform for the queues, alarms and worker deployment
dashboards/    Grafana dashboard for the alert signals
docs/          the investigation, one question per page
```

The starting worker, its 6 original tests and the first Terraform file came with the exercise. The investigation,
fixes, new tests, alerts and documents are the work shown here.
