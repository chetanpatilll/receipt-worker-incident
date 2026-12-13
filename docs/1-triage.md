# 1. Triage: how bad is it?

[Back to the README](../README.md) · Next: [Wrong matches](2-wrong-matches.md)

## The numbers

Production only, receipts uploaded 1–4 December 2026 (UTC).

| Measure | Count | What it includes |
|---|--:|---|
| Wrong or duplicate matches | **460** | 227 receipts matched more than once, plus 233 matched once to the wrong transaction |
| Never processed | **25** | Still "Processing", with no match saved |
| Customers affected | **31** | Companies with at least one receipt in either group |
| First wrong match | **09:19:23 on 1 Dec** | 20 minutes after the release began rolling out at 08:59 |

Another **28 receipts** wrongly said "No match found". Counting those, the incident touched 513 receipts and 33
customers.

## How they were counted

1. **Scope.** The dashboards mixed production with a test environment. The data export is production only: its daily
   attachment counts equal the production queue's sent-message counts on all 7 days.
2. **Duplicates.** Receipts with more than one saved match. 202 came from queue re-deliveries and 25 from receipts with
   two attachments.
3. **Wrong single matches.** Receipts whose matched transaction has a different amount or currency. There were none in
   the three days before the release.
4. **Never processed.** Receipts still marked `PROCESSING` with no match row.

## Cross-checks

- The logs and the database export give the **same 227** duplicated receipts.
- The dead-letter queue held 28 messages: the 25 stuck receipts, plus 3 messages for receipts that were processed anyway.
- Kubernetes recorded 92 out-of-memory kills, all after the release.
