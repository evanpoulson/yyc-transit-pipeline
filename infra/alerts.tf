resource "aws_sns_topic" "alerts" {
  name = "yyc-transit-alerts"
}

resource "aws_sns_topic_policy" "alerts" {
  arn = aws_sns_topic.alerts.arn

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AccountOwnerAccess"
        Effect = "Allow"
        Principal = {
          AWS = "*"
        }
        Action = [
          "SNS:GetTopicAttributes",
          "SNS:SetTopicAttributes",
          "SNS:AddPermission",
          "SNS:RemovePermission",
          "SNS:DeleteTopic",
          "SNS:Subscribe",
          "SNS:ListSubscriptionsByTopic",
          "SNS:Publish",
        ]
        Resource = aws_sns_topic.alerts.arn
        Condition = {
          StringEquals = {
            "AWS:SourceOwner" = data.aws_caller_identity.current.account_id
          }
        }
      },
      {
        Sid    = "AllowEventBridgePublish"
        Effect = "Allow"
        Principal = {
          Service = "events.amazonaws.com"
        }
        Action   = "sns:Publish"
        Resource = aws_sns_topic.alerts.arn
        Condition = {
          ArnEquals = {
            "aws:SourceArn" = aws_cloudwatch_event_rule.loader_task_failed.arn
          }
        }
      },
    ]
  })
}

# ------------------------------------------------------------------------------
# Catcher alerts
# ------------------------------------------------------------------------------

resource "aws_cloudwatch_log_metric_filter" "catcher_errors" {
  name           = "catcher-errors"
  pattern        = "\"ERROR\""
  log_group_name = aws_cloudwatch_log_group.catcher.name

  metric_transformation {
    name          = "CatcherErrors"
    namespace     = "YYCTransit"
    value         = "1"
    default_value = "0"
  }
}

resource "aws_cloudwatch_metric_alarm" "catcher_error" {
  alarm_name          = "catcher-error-alarm"
  alarm_description   = "Catcher logged 10+ errors in 5 min (sustained failure, not transient)"
  namespace           = "YYCTransit"
  metric_name         = "CatcherErrors"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  datapoints_to_alarm = 1
  threshold           = 10
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "catcher_silent" {
  alarm_name          = "catcher-silent-alarm"
  alarm_description   = "Catcher has logged nothing for 5 min - likely died or hung"
  namespace           = "AWS/Logs"
  metric_name         = "IncomingLogEvents"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  datapoints_to_alarm = 1
  threshold           = 1
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "breaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    LogGroupName = aws_cloudwatch_log_group.catcher.name
  }
}

# ------------------------------------------------------------------------------
# Loader alerts
# ------------------------------------------------------------------------------

# Instant alert on any loader task crash, OOM (exitCode 137), or startup failure.
resource "aws_cloudwatch_event_rule" "loader_task_failed" {
  name        = "yyc-transit-loader-task-failed"
  description = "Notify SNS immediately when a yyc-transit-loader ECS task fails, goes OOM, or fails to start."

  event_pattern = jsonencode({
    source      = ["aws.ecs"]
    detail-type = ["ECS Task State Change"]
    detail = {
      clusterArn        = [aws_ecs_cluster.main.arn]
      taskDefinitionArn = [{ prefix = "${aws_ecs_task_definition.loader.arn_without_revision}:" }]
      lastStatus        = ["STOPPED"]
      "$or" = [
        {
          containers = {
            exitCode = [{ anything-but = 0 }]
          }
        },
        {
          stopCode = ["TaskFailedToStart"]
        },
      ]
    }
  })
}

resource "aws_cloudwatch_event_target" "loader_task_failed_sns" {
  rule      = aws_cloudwatch_event_rule.loader_task_failed.name
  target_id = "send-to-sns"
  arn       = aws_sns_topic.alerts.arn

  input_transformer {
    input_paths = {
      time            = "$.time"
      taskArn         = "$.detail.taskArn"
      command         = "$.detail.overrides.containerOverrides[0].command"
      stopCode        = "$.detail.stopCode"
      stoppedReason   = "$.detail.stoppedReason"
      exitCode        = "$.detail.containers[0].exitCode"
      containerReason = "$.detail.containers[0].reason"
    }
    input_template = "\"YYC Transit loader task failed\\nTime: <time>\\nTask: <taskArn>\\nCommand: <command>\\nStop code: <stopCode>\\nStopped reason: <stoppedReason>\\nExit code: <exitCode>\\nContainer reason: <containerReason>\\nLogs: /yyc-transit/loader\""
  }
}

# Catches any single EventBridge loader schedule failing to invoke ecs:RunTask.
resource "aws_cloudwatch_metric_alarm" "loader_scheduler_dropped" {
  alarm_name          = "loader-scheduler-dropped-alarm"
  alarm_description   = "EventBridge Scheduler dropped a yyc-transit loader invocation (IAM, target, or launch error)"
  namespace           = "AWS/Scheduler"
  metric_name         = "InvocationDroppedCount"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  datapoints_to_alarm = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    ScheduleGroup = aws_scheduler_schedule_group.main.name
  }
}

# Dead-man's switch: fires if zero loaders complete across 25 consecutive hours
# (24h daily cadence + 1h grace buffer for runtime jitter). Auto-silences when
# loader_schedules_enabled is false.
resource "aws_cloudwatch_log_metric_filter" "loader_completions" {
  name           = "loader-completions"
  pattern        = "?\"finished bronze load for\" ?\"skipping bronze load\""
  log_group_name = aws_cloudwatch_log_group.loader.name

  metric_transformation {
    name      = "LoaderCompletions"
    namespace = "YYCTransit"
    value     = "1"
  }
}

resource "aws_cloudwatch_metric_alarm" "loader_missing_run" {
  alarm_name          = "loader-missing-run-alarm"
  alarm_description   = "No yyc-transit bronze loader completed in the last 25 hours"
  namespace           = "YYCTransit"
  metric_name         = "LoaderCompletions"
  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 25
  datapoints_to_alarm = 25
  threshold           = 1
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "breaching"
  actions_enabled     = var.loader_schedules_enabled
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

# Catches GTFS-RT loader runs that exit 0 but write nothing (e.g., upstream empty
# feed outage or 100% parse failures). Quiet transit_schedule days log
# "skipping bronze load" and do not trigger this alarm.
resource "aws_cloudwatch_log_metric_filter" "loader_empty_outputs" {
  name           = "loader-empty-outputs"
  pattern        = "?\"skipping data upload for\" ?\"skipping archive upload for\""
  log_group_name = aws_cloudwatch_log_group.loader.name

  metric_transformation {
    name      = "LoaderEmptyOutputs"
    namespace = "YYCTransit"
    value     = "1"
  }
}

resource "aws_cloudwatch_metric_alarm" "loader_empty_output" {
  alarm_name          = "loader-empty-output-alarm"
  alarm_description   = "A GTFS-RT bronze loader exited cleanly but skipped uploading data.parquet or raw.tar.zst"
  namespace           = "YYCTransit"
  metric_name         = "LoaderEmptyOutputs"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  datapoints_to_alarm = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}
