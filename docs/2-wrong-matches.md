# 2. Why were receipts matched to the wrong transaction?

[Back to the README](../README.md) · Previous: [Triage](1-triage.md) · Next: [Vanished receipts](3-vanished-receipts.md)

**Short answer:** jobs ran longer than the queue's 300-second timeout, so a second worker received the same receipt.
Nothing checked whether it was already matched, and the second run saved the next-best, wrong transaction.

## The chain

1. The release moved OCR into the worker. Each pod still ran **8 processes**, one per *node* CPU, with a limit of
   2 CPUs and 2 GiB.
2. OCR slowed from a median of **10 s to 56 s per page**. 217 saves took longer than 300 s.
3. After 300 s, SQS assumed the worker had died and delivered the message again.
4. The second worker's "taken" check counted the receipt's **own** first match as someone else's, so it skipped the
   right transaction and saved the runner-up.
5. The app shows the latest match, which is the wrong one.
6. Each wrong save took another receipt's real transaction. Of the **233** wrong single matches, 211 trace back to a
   duplicate save.

A second, smaller path: a receipt with two attachments puts two messages on the queue, and both were matched
independently (25 receipts).

## One receipt, start to finish

`rcp_0fssv9vwb69v` has one page and was never hit by a memory kill, so it shows the timeout race on its own.

```text
09:21:21.334  message received  attempt=1  worker A
09:26:21.927  message received  attempt=2  worker B    300.6 s later, attempt 1 still running
09:27:03.749  match saved       score=0.92 attempt=1   574.96 AED, correct (took 342 s)
09:27:44.067  match saved       score=0.52 attempt=2   270.05 AED, wrong
```

## The evidence

| Check | Result |
|---|---|
| Receipts saved more than once | 227 in the logs, and the same 227 in the database export |
| Receipts delivered again by SQS | 581; none in the 9 hours before the release |
| Time from first delivery to re-delivery, for duplicates | Median 300.5 s, minimum 300.0 s |
| Processing time per receipt | Median 69 s after the release, 18 s before |
| Peak memory per new pod | 1.997 GiB, against a 2 GiB limit |

<details>
<summary>Queries used</summary>

```text
# LogQL: receipts saved more than once
count(sum by (receipt_id) (count_over_time(
  {service_name="receipt-worker", deployment_environment="prod"}
  |= `msg="match saved"` | logfmt [96h])) > 1)

# LogQL: saves slower than the 300 s visibility timeout
sum(count_over_time(
  {service_name="receipt-worker", deployment_environment="prod"}
  |= `msg="match saved"` | logfmt | duration_ms > 300000 [96h]))

# PromQL: peak memory per pod, in GiB
max by (pod) (max_over_time(
  container_memory_working_set_bytes{deployment_environment="prod"}[96h])) / 2^30
```

</details>

## What was ruled out

| Theory | Why not |
|---|---|
| The scoring is wrong | The first save was correct in 225 of 227 duplicates. The same checks flag none of 7,694 matches before the release |
| Customers uploaded twice | 579 of 581 re-delivered receipts reuse one message ID |
| Bad transaction data | No duplicate transaction IDs, and the right transaction exists for every duplicate |
| Database errors | They start at 10:04, after the first wrong save at 09:19 |
| Test traffic mixed in | Every log line used is tagged as production |
| Clock skew | Log times match their own timestamps exactly |
| Poor OCR quality | Low-confidence reads moved only from 1.9% to 2.7% |

**Side finding:** production's match scores differ from this repo's matcher on every save. It stored 165 matches below
the 0.6 minimum the code sets, and all of them were wrong.
