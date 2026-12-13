# 4. Infrastructure changes

[Back to the README](../README.md) · Previous: [Vanished receipts](3-vanished-receipts.md) · Next: [Alerts](5-alerts.md)

All changes are in [infra/main.tf](../infra/main.tf). `terraform fmt -check` and `terraform validate` pass.
`plan` and `apply` were not run, because they need production credentials.

> [!WARNING]
> Terraform had drifted from what was running: a different namespace, image registry and entry point, and no database
> secret. Import the live resources first, then check that `terraform plan` shows only the changes below.

## What changed

| Setting | Before | After | Why |
|---|---|---|---|
| Deployment definition | Drifted | Matches production | Applying the old file would have created a second, broken deployment |
| Image tag | Stale default | Must be set | A stale default can ship the wrong build |
| CPU request | 1 | 2 | Each of the 2 processes gets a full CPU |
| Memory request | 1 GiB | 2 GiB | Reserves what the worker really uses |
| Memory limit | 2 GiB | 3 GiB | Headroom above the point where pods were killed |
| Replicas | 3 running | 4 | Covers the morning peak with fewer processes per pod |
| Visibility timeout | 300 s | 900 s | The longest save took 825 s |
| Backlog alarm | 500 messages | 100 messages | The queue peaked at 13, so 500 could never fire |
| Dead-letter alarm | None | Any message pages on-call | 28 messages arrived unnoticed |
| Oldest-message alarm | None | Over 10 minutes pages on-call | It was never above 30 s before the release |
| Re-delivery alarm | None | More than 2 per 5 minutes, twice, posts to chat | Would have fired 4 minutes before the first wrong match |

The queue's retry limit and the worker's `MAX_RECEIVE_COUNT` now come from one value, so they can't drift apart.

## What could go wrong

| Risk | How it is handled |
|---|---|
| The new image may use a different entry point | It is a variable, and the rollout stalls rather than taking production down |
| Larger pods need more room | The cluster may need another node |
| A 900 s timeout delays retries if an image has no heartbeat | The fixed worker sets its own, shorter lease |
| 2 processes per pod may be too few | The backlog and message-age alarms will show it |
| Paging needs an endpoint | Until `pager_endpoint` is set, alarms only reach chat |

## Left alone on purpose

- **Retry limit of 3.** More attempts would only delay the alarm.
- **CPU limit of 2.** It is what makes the worker choose 2 processes.
- **Message retention.** It played no part in the incident.
- **Autoscaling.** It needs a queue metrics adapter this stack doesn't have.
