# 6. Postmortem: receipts matched wrongly or never processed

[Back to the README](../README.md) · Previous: [Alerts](5-alerts.md)

Blameless: this describes what the system and the process allowed, not who made a mistake. All times are UTC.

## Summary

On 1 December 2026 at 09:00, a release moved receipt OCR into the receipt worker without resizing its pods. Jobs slowed
down and pods ran out of memory. The queue re-sent slow or killed jobs, and the worker matched them twice or lost them.
It took 3 days and 5 hours to open an incident, during customers' November month-end close.

## Impact

- **460 receipts** on a wrong transaction, or on two. In 225 of the 227 duplicates, the correct first match is still
  stored.
- **25 receipts** never processed. 16 of them are PDFs of 15–24 pages.
- **28 receipts** wrongly marked "No match found".
- **31 of the 241 customers** uploading that week had a wrong, duplicate or stuck receipt. Counting the false
  "No match found" results, 33 did.

## Timeline

| Time | Event |
|---|---|
| 28 Nov – 1 Dec | The release runs in the test environment. Memory reaches 3.32 GiB without a kill, at about a quarter of production load |
| 1 Dec, 08:59 | The release rolls out to production |
| 1 Dec, 09:05 | First out-of-memory kill. No alert |
| 1 Dec, 09:19 | First wrong match saved |
| 1 Dec, 10:04 | First database error saved as "No match found" |
| 1 Dec, 23:05 | First receipt reaches the dead-letter queue. No alert |
| 4 Dec, 12:42 | A customer emails Support |
| 4 Dec, 14:20 | Support opens a Sev 2 incident |

## Root causes

1. **The workload changed and the sizing did not.** 8 processes shared a 2-CPU, 2 GiB pod.
2. **The worker assumed each message arrives once.** Nothing checked for an existing match.
3. **Killed jobs left no trace.** An out-of-memory kill runs no code, so the status never changed.
4. **Errors were read as answers.** A failed lookup became "No match found".
5. **Nothing alarmed.** The only alarm could not fire, and the dead-letter queue had none.

**Contributing factors:** the test environment had a higher memory limit and less load, production's matcher accepted
scores below the code's minimum, and Terraform had drifted from what was running.

## What went well

- Logs carry receipt, message, attempt and pod IDs, so almost every failure could be traced exactly.
- The dead-letter queue kept the stuck messages, so they can be re-run.
- Support escalated with receipt IDs grouped by symptom.

## What went badly

- Customers found the problem before we did.
- The release was never tested at production limits and load, and had no canary.
- Support's advice to upload again could not help stuck receipts.

## Action items

| Action | Owner | Priority |
|---|---|:-:|
| Roll back until the fix is deployed | On-call | P0 |
| Give Support a per-customer list of affected receipts | Engineering, Support | P0 |
| Deploy the worker fix, then re-queue the dead-letter messages | Engineering | P0 |
| Repair existing matches from a review list that people confirm | Engineering, Customer Success | P0 |
| Apply the Terraform changes and turn on the alerts | Platform | P1 |
| Add unique database indexes, and show "Needs review" in the app | Engineering, Product | P1 |
| Test heavy releases at production limits, with a canary | Engineering, Platform | P2 |
| Find out why database connections drop | Engineering, Database | P2 |
