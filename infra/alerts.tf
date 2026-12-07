resource "aws_sns_topic" "alerts" {
  name = "yyc-transit-alerts"
}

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
