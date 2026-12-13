# 5. Alerts

[Back to the README](../README.md) · Previous: [Infrastructure](4-infrastructure.md) · Next: [Postmortem](6-postmortem.md)

Three alerts, most important first. Each was replayed against the incident data, and none fires before the release.

| Response starts after | Receipts already damaged |
|---|--:|
| Alert 1, plus 15 minutes to roll back | **1** of 485 |
| Alert 3, plus 30 minutes | 39 of 485 |
| The first customer email (what happened) | 431 of 485 |

## Alert 1: worker containers are restarting

**Catches** out-of-memory kills, the cause of every stuck receipt and an early sign of the overload behind the wrong
matches. Error-log alerts miss them, because a killed process writes no log line.

```promql
sum(increase(kube_pod_container_status_restarts_total{
  deployment_environment="prod", container="receipt-worker"}[15m])) > 0
```

- **Fires:** on any restart. It would have fired at 09:06, 13 minutes before the first wrong match.
- **Notifies:** pages the on-call engineer.
- **First action:** check for a recent deploy. If restarts began after it, roll back first and investigate later.

```bash
kubectl -n receipts rollout history deploy/receipt-worker
kubectl -n receipts rollout undo deploy/receipt-worker
```

## Alert 2: a receipt was matched more than once

**Catches** the wrong result itself. The fixed worker refuses a second save, so any hit means that guard has failed.

```logql
count(sum by (receipt_id) (count_over_time(
  {service_name="receipt-worker", deployment_environment="prod"}
  |= `msg="match saved"` | logfmt [30m])) > 1) > 0
```

- **Fires:** on any receipt with two saves in 30 minutes. It would have fired at 09:20.
- **Notifies:** pages on-call and tells Customer Support that matches may be wrong.
- **First action:** stop new damage by rolling back, or scale the worker to zero. Messages wait safely in the queue.

## Alert 3: the dead-letter queue is not empty

**Catches** receipts that failed every attempt and would otherwise show "Processing" forever.

- **Metric:** CloudWatch `ApproximateNumberOfMessagesVisible` on the dead-letter queue, maximum over 5 minutes.
- **Fires:** above 0. It would have fired on 1 December at 23:05, 2.6 days before the customer email.
- **Notifies:** pages the on-call engineer.
- **First action:** don't re-queue yet, because the same receipts will fail the same way. Find the cause, fix it, then
  re-queue.

## Dashboard

[receipt-worker-alerts.json](../dashboards/receipt-worker-alerts.json) puts cause and impact side by side: restarts,
memory per pod, duplicate matches, re-deliveries and errors. It expects Grafana data sources with the IDs `prometheus`
and `loki`.
