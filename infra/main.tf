terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.31"
    }
  }
}

provider "aws" {
  region = var.region
}

provider "kubernetes" {
  config_path    = "~/.kube/config"
  config_context = var.kube_context
}

variable "region" {
  type    = string
  default = "me-central-1"
}

variable "kube_context" {
  type    = string
  default = "prod"
}

variable "environment" {
  type    = string
  default = "prod"
}

# The running deployment lives in "receipts", not "expenses" (Terraform had drifted).
variable "namespace" {
  type    = string
  default = "receipts"
}

# The running image comes from account 111122223333 (placeholder id), not the one Terraform had.
variable "ecr_registry" {
  type    = string
  default = "111122223333.dkr.ecr.me-central-1.amazonaws.com"
}

# No default: the old default (2026.12.01-4f2c9e1) is not what runs, and a stale default could ship the
# wrong build. Pass the tag of the build that contains the worker fix (or the last vendor-OCR tag to roll back).
variable "image_tag" {
  type        = string
  description = "receipt-worker image tag to deploy"
  validation {
    condition     = length(trimspace(var.image_tag)) > 0
    error_message = "image_tag must be set explicitly."
  }
}

# The running pods start `node src/main.js` ; the repo keeps the code in worker/.
# Defaults to what runs today; override at apply time if the new image's layout differs (unconfirmed).
variable "worker_entrypoint" {
  type        = list(string)
  description = "Container command for the receipt worker"
  default     = ["node", "src/main.js"]
}

# Live runs 3; each pod now runs 2 worker processes instead of 8, so keep 4 for headroom at the
# morning peak (~8 messages/min) and while one pod runs a degraded, exclusive last attempt.
variable "replicas" {
  type    = number
  default = 4
}

# Optional HTTPS endpoint for paging (e.g. a PagerDuty SNS integration URL). Empty = no page subscription.
variable "pager_endpoint" {
  type    = string
  default = ""
}

locals {
  tags = {
    service     = "receipt-worker"
    team        = "expenses"
    environment = var.environment
  }

  # One value for the queue's redrive policy and the worker's MAX_RECEIVE_COUNT, so they cannot drift:
  # the worker writes NEEDS_REVIEW before the attempt that SQS will dead-letter after.
  max_receive_count = 3
}

# --- queues -----------------------------------------------------------------

resource "aws_sqs_queue" "receipt_processing_dlq" {
  name                      = "receipt-processing-dlq"
  message_retention_seconds = 1209600
  tags                      = local.tags
}

resource "aws_sqs_queue" "receipt_processing" {
  name = "receipt-processing"
  # 300 s was shorter than real processing (217 saves took longer; max 825 s), so SQS handed running jobs
  # to a second worker. The fixed worker sets its own per-job lease and heartbeat at once; this default
  # covers any consumer that does not (e.g. a rollback image).
  visibility_timeout_seconds = 900
  message_retention_seconds  = 345600
  receive_wait_time_seconds  = 20

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.receipt_processing_dlq.arn
    maxReceiveCount     = local.max_receive_count
  })

  tags = local.tags
}

resource "aws_sqs_queue_redrive_allow_policy" "receipt_processing_dlq" {
  queue_url = aws_sqs_queue.receipt_processing_dlq.id

  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.receipt_processing.arn]
  })
}

# --- alerting -----------------------------------------------------------------

resource "aws_sns_topic" "receipt_alerts_slack" {
  name = "receipt-alerts-slack"
  tags = local.tags
}

# Customer-impacting conditions page the on-call engineer; capacity warnings go to Slack only.
resource "aws_sns_topic" "receipt_alerts_pager" {
  name = "receipt-alerts-pager"
  tags = local.tags
}

resource "aws_sns_topic_subscription" "receipt_alerts_pager" {
  count                  = var.pager_endpoint == "" ? 0 : 1
  topic_arn              = aws_sns_topic.receipt_alerts_pager.arn
  protocol               = "https"
  endpoint               = var.pager_endpoint
  endpoint_auto_confirms = true
}

# Any message in the DLQ is a receipt a customer is waiting on. In the incident the DLQ went 0 -> 28
# from 2026-12-01T23:05Z with no alarm.
resource "aws_cloudwatch_metric_alarm" "receipt_processing_dlq_not_empty" {
  alarm_name          = "receipt-processing-dlq-not-empty"
  alarm_description   = "Receipts failed every attempt and are in receipt-processing-dlq. Runbook: check OOMKilled/errors, fix, then redrive."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = aws_sqs_queue.receipt_processing_dlq.name
  }

  alarm_actions = [aws_sns_topic.receipt_alerts_pager.arn, aws_sns_topic.receipt_alerts_slack.arn]
  ok_actions    = [aws_sns_topic.receipt_alerts_slack.arn]
  tags          = local.tags
}

# Oldest message age: never above 30 s before the release, above 600 s from 2026-12-01T10:00Z.
# Two 5-minute periods so one large PDF does not page anyone.
resource "aws_cloudwatch_metric_alarm" "receipt_processing_oldest_message_age" {
  alarm_name          = "receipt-processing-oldest-message-age"
  alarm_description   = "Receipts are waiting or being retried: the oldest message is over 10 minutes old."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateAgeOfOldestMessage"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 2
  datapoints_to_alarm = 2
  threshold           = 600
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = aws_sqs_queue.receipt_processing.name
  }

  alarm_actions = [aws_sns_topic.receipt_alerts_pager.arn, aws_sns_topic.receipt_alerts_slack.arn]
  ok_actions    = [aws_sns_topic.receipt_alerts_slack.arn]
  tags          = local.tags
}

# Redeliveries (received - sent): between -1 and +1 per 5 min before the release; 3 in both the 09:05Z and
# 09:10Z periods on 2026-12-01, so it fires at ~09:15Z, 4 minutes before the first wrong match was saved.
resource "aws_cloudwatch_metric_alarm" "receipt_processing_redeliveries" {
  alarm_name          = "receipt-processing-redeliveries"
  alarm_description   = "SQS is redelivering receipt messages (jobs outliving their lease or workers dying)."
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  datapoints_to_alarm = 2
  threshold           = 2
  treat_missing_data  = "notBreaching"

  metric_query {
    id          = "redeliveries"
    expression  = "received - sent"
    label       = "Redeliveries per 5 min"
    return_data = true
  }

  metric_query {
    id = "received"
    metric {
      namespace   = "AWS/SQS"
      metric_name = "NumberOfMessagesReceived"
      period      = 300
      stat        = "Sum"
      dimensions = {
        QueueName = aws_sqs_queue.receipt_processing.name
      }
    }
  }

  metric_query {
    id = "sent"
    metric {
      namespace   = "AWS/SQS"
      metric_name = "NumberOfMessagesSent"
      period      = 300
      stat        = "Sum"
      dimensions = {
        QueueName = aws_sqs_queue.receipt_processing.name
      }
    }
  }

  alarm_actions = [aws_sns_topic.receipt_alerts_slack.arn]
  ok_actions    = [aws_sns_topic.receipt_alerts_slack.arn]
  tags          = local.tags
}

# Backlog by count. The old threshold of 500 could never fire (the incident peaked at 13 visible);
# 100 for 15 minutes means workers are falling behind. Slack only: the age alarm pages.
resource "aws_cloudwatch_metric_alarm" "receipt_processing_backlog" {
  alarm_name          = "receipt-processing-backlog"
  alarm_description   = "receipt-processing has a backlog"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 3
  threshold           = 100
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = aws_sqs_queue.receipt_processing.name
  }

  alarm_actions = [aws_sns_topic.receipt_alerts_slack.arn]
  ok_actions    = [aws_sns_topic.receipt_alerts_slack.arn]
  tags          = local.tags
}

# --- worker -------------------------------------------------------------------
# Matches the running deployment so an apply does not break production, plus the
# worker settings. Import first: terraform import kubernetes_deployment.receipt_worker receipts/receipt-worker

resource "kubernetes_deployment" "receipt_worker" {
  metadata {
    name      = "receipt-worker"
    namespace = var.namespace
    labels = {
      app  = "receipt-worker"
      team = "expenses"
    }
  }

  spec {
    replicas               = var.replicas
    revision_history_limit = 10

    selector {
      match_labels = {
        app = "receipt-worker"
      }
    }

    strategy {
      type = "RollingUpdate"
      rolling_update {
        max_surge       = "1"
        max_unavailable = "0"
      }
    }

    template {
      metadata {
        labels = {
          app = "receipt-worker"
          # Grafana/Loki/Prometheus separate prod from UAT with this label.
          deployment_environment = var.environment
        }
        annotations = {
          "prometheus.io/scrape" = "true"
          "prometheus.io/port"   = "9102"
        }
      }

      spec {
        service_account_name = "receipt-worker"
        # Long enough for the worker to hand its in-flight messages back to SQS on SIGTERM.
        termination_grace_period_seconds = 30

        node_selector = {
          "node.kubernetes.io/instance-type" = "m7g.2xlarge"
        }

        container {
          name    = "receipt-worker"
          image   = "${var.ecr_registry}/receipt-worker:${var.image_tag}"
          command = var.worker_entrypoint

          env {
            name  = "QUEUE_URL"
            value = aws_sqs_queue.receipt_processing.url
          }
          # The running image reads SQS_QUEUE_URL; keep both until every image reads QUEUE_URL.
          env {
            name  = "SQS_QUEUE_URL"
            value = aws_sqs_queue.receipt_processing.url
          }
          env {
            name  = "AWS_REGION"
            value = var.region
          }
          env {
            name  = "LOG_LEVEL"
            value = "INFO"
          }
          env {
            name  = "DEPLOYMENT_ENVIRONMENT"
            value = var.environment
          }
          env {
            name = "DATABASE_URL"
            value_from {
              secret_key_ref {
                name = "receipt-worker-db"
                key  = "url"
              }
            }
          }
          # Worker settings.
          env {
            name  = "MAX_RECEIVE_COUNT"
            value = tostring(local.max_receive_count)
          }
          env {
            # Prod's scorer: every correct match scored >= 0.91, every wrong one <= 0.71.
            name  = "AUTO_MATCH_MIN"
            value = "0.8"
          }
          env {
            # Pages in flight per pod; pods were OOMKilled at a median of 21.
            name  = "POD_PAGE_BUDGET"
            value = "12"
          }
          env {
            # workerCount() = min(CPU limit 2, 3Gi / 512Mi = 6) = 2 processes per pod (was 8).
            name  = "WORKER_MEMORY_BUDGET_MB"
            value = "512"
          }

          port {
            name           = "metrics"
            container_port = 9102
          }

          liveness_probe {
            http_get {
              path = "/healthz"
              port = 9102
            }
            period_seconds    = 30
            failure_threshold = 3
          }

          resources {
            # CPU request = limit: the 2 OCR processes get 2 full CPUs instead of 8 processes sharing them.
            # Memory limit 3Gi: headroom above the 2Gi at which pods were OOMKilled 92 times.
            requests = {
              cpu    = "2"
              memory = "2Gi"
            }
            limits = {
              cpu    = "2"
              memory = "3Gi"
            }
          }
        }
      }
    }
  }
}
