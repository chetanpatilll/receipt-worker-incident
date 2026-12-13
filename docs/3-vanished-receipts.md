# 3. Why were some receipts never processed?

[Back to the README](../README.md) · Previous: [Wrong matches](2-wrong-matches.md) · Next: [Infrastructure](4-infrastructure.md)

**Short answer:** the pod ran out of memory on every attempt. After the third, SQS moved the message to a dead-letter
queue that nobody watched, and the receipt stayed on "Processing".

## The chain

1. Up to 8 receipts ran at once in one 2 GiB pod.
2. When the pages in progress added up (a median of **21** at a kill, against 4 normally), the pod hit its limit and was
   killed. Every receipt on it died, including small ones.
3. SQS delivered the message again after 300 s, and the same thing happened.
4. After 3 deliveries, SQS moved it to the dead-letter queue.
5. No alarm watched that queue, and no code marked the receipt as failed.

## One receipt, three attempts

`rcp_hbk4d9nsb1f9`, 7 pages, uploaded 2 December at 06:28:38.

| Attempt | Received | What happened |
|:-:|---|---|
| 1 | 06:28:39 | Pod killed 29 s later |
| 2 | 06:33:39 | Pod killed 19 s later |
| 3 | 06:38:40 | Pod killed 19 s later, then dead-lettered |

## Large files were hit hardest

| Pages | Stuck | Uploaded since the release | Share stuck |
|---|--:|--:|--:|
| 1 | 2 | 12,976 | under 0.1% |
| 2–3 | 1 | 2,048 | under 0.1% |
| 4–9 | 6 | 424 | 1.4% |
| 10–14 | 0 | 9 | 0% |
| 15–24 | 16 | 28 | **57%** |

Before the release none got stuck, including 18 receipts of 15–24 pages. Size alone doesn't decide it: a one-page
receipt was lost because it shared a pod with an 18-page one.

All 25 stuck receipts were delivered 3 times. Of those 75 attempts, 64 were logged and none finished. The other 11 lost
their log lines, and each lines up with a kill.

## The other bug: false "No match found"

28 of the 242 "No match found" receipts had a transaction with the same company, amount and currency within 3 days.

- **27 were a swallowed database error.** The lookup caught the error and returned an empty list, which was saved as a
  final answer. Each one follows a dropped connection on the same process by 4 ms.
- **1 is unexplained.** Its transaction had gone to another wrongly matched receipt, so it is probably a knock-on effect.

## What was ruled out

- **SQS losing messages:** all 25 were received.
- **Failed database writes:** no stuck attempt got as far as a write.
- **Bad files or OCR errors:** no stuck receipt logged an error; every attempt ended in a kill.
