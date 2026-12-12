# The ingest Lambda (quake_lake.handler.lambda_handler) and the EventBridge schedules
# that invoke it. The package is src/ zipped: the handler needs only the standard
# library and boto3, which the Python runtime provides.

terraform {
  required_version = ">= 1.9"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.74"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.8"
    }
  }
}

variable "function_name" {
  description = "Name of the Lambda function (and of its log group and role)."
  type        = string
}

variable "source_dir" {
  description = "The folder holding the quake_lake package (the repository's src/)."
  type        = string
}

variable "package_path" {
  description = "Where to write the zip the function is deployed from."
  type        = string
}

variable "bronze" {
  description = "The bucket the handler writes to (a bucket module), its name and ARN together."
  type        = object({ bucket = string, arn = string })
}

variable "schedules" {
  description = "For each schedule: its EventBridge expression, the handler's event (JSON), and the hours without a run before its alarm."
  type = map(object({
    expression        = string
    event             = string
    alarm_after_hours = number
  }))
  validation {
    # Every hour in the alarm's window must be empty: 2 at least, since the newest may not
    # hold the latest run's metric yet. (CloudWatch refuses more than 168, on apply.)
    condition     = alltrue([for s in var.schedules : s.alarm_after_hours >= 2])
    error_message = "alarm_after_hours must be 2 or more."
  }
}

variable "alarm_email" {
  description = "An address the alarms email (AWS first sends it a link to confirm). Empty: no subscription."
  type        = string
  default     = ""
  validation {
    condition     = can(regex("^$|^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.alarm_email))
    error_message = "alarm_email must be empty or one email address."
  }
}

variable "memory_mb" {
  description = "Memory for the function; Lambda's CPU share grows with it."
  type        = number
  default     = 256
}

variable "timeout_s" {
  description = "Hard cap on one invocation (a stalled USGS request has no shorter bound)."
  type        = number
  default     = 300
}

variable "log_retention_days" {
  description = "Days CloudWatch keeps the function's logs."
  type        = number
  default     = 30
}

data "archive_file" "package" {
  type             = "zip"
  source_dir       = var.source_dir
  output_path      = var.package_path
  excludes         = ["**/__pycache__/**"]
  output_file_mode = "0644" # the same zip, and hash, from Windows and Linux checkouts
  # shortcut: any other untracked file under src/ is packaged too, so the hash matches only
  # a clean checkout; package from an export of the commit if that ever matters.
}

resource "aws_cloudwatch_log_group" "this" {
  name              = "/aws/lambda/${var.function_name}"
  retention_in_days = var.log_retention_days
}

resource "aws_iam_role" "this" {
  name = var.function_name
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

# What the handler does and nothing more: write objects into bronze, and its own logs.
# No list, read or delete: it never needs them, so a bug can't delete bronze (and bronze
# is versioned, so an overwrite can be undone for 30 days).
resource "aws_iam_role_policy" "this" {
  name = "ingest"
  role = aws_iam_role.this.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "WriteBronze"
        Effect   = "Allow"
        Action   = "s3:PutObject"
        Resource = "${var.bronze.arn}/*"
      },
      {
        Sid      = "WriteOwnLogs"
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.this.arn}:*"
      },
    ]
  })
}

resource "aws_lambda_function" "this" {
  function_name    = var.function_name
  role             = aws_iam_role.this.arn
  runtime          = "python3.12"
  handler          = "quake_lake.handler.lambda_handler"
  filename         = data.archive_file.package.output_path
  source_code_hash = data.archive_file.package.output_base64sha256
  memory_size      = var.memory_mb
  timeout          = var.timeout_s

  environment {
    variables = {
      BRONZE_URI = "s3://${var.bronze.bucket}"
    }
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.this.name
  }

  # The role's policy must exist before the first invocation can write anything.
  depends_on = [aws_iam_role_policy.this]
}

# A failed invocation is retried twice, about 1 and 3 minutes later (Lambda's default for
# EventBridge's asynchronous calls, written down so the tests hold it). fetch()'s own
# retries span about 7 s; these outlast a short BMKG outage, and BMKG's feeds forget.
# The cost: the handler fails only after writing every feed that worked, so a retry
# writes those again (about 10 KB; silver drops the repeats).
resource "aws_lambda_function_event_invoke_config" "this" {
  function_name          = aws_lambda_function.this.function_name
  maximum_retry_attempts = 2
}

resource "aws_cloudwatch_event_rule" "this" {
  for_each            = var.schedules
  name                = "${var.function_name}-${each.key}"
  schedule_expression = each.value.expression
}

resource "aws_cloudwatch_event_target" "this" {
  for_each = var.schedules
  rule     = aws_cloudwatch_event_rule.this[each.key].name
  arn      = aws_lambda_function.this.arn
  input    = each.value.event
}

resource "aws_lambda_permission" "this" {
  for_each      = var.schedules
  statement_id  = "events-${each.key}"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.this.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.this[each.key].arn
}

# Alarms. A scheduled ingest's real risk is stopping without a sound, so besides the
# function's own failures each schedule has an alarm on its runs not happening at all.

# Not KMS-encrypted: CloudWatch can't publish to a topic under the AWS-managed SNS key, and
# a key of our own costs $1 a month; the messages hold alarm names and counts, nothing private.
resource "aws_sns_topic" "alarms" {
  name = "${var.function_name}-alarms"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alarm_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}

# Errors: an invocation that failed (each retry counts again; the handler fails when any
# feed or source does, after writing the rest). Throttles: Lambda retries a throttled
# asynchronous event for up to 6 hours and then drops it with no error, so Errors alone
# would miss it; this alarms at the first throttle, before anything is lost (rare at two
# invocations an hour; AsyncEventsDropped would only alarm at the loss). Lambda's metrics can't tell which schedule invoked the function, so these
# watch the function; the schedule alarms below are per rule.
resource "aws_cloudwatch_metric_alarm" "function" {
  for_each            = toset(["Errors", "Throttles"])
  alarm_name          = "${var.function_name}-${lower(each.key)}"
  alarm_description   = "${var.function_name}: ${lower(each.key)} in the last hour. Its logs: ${aws_cloudwatch_log_group.this.name}."
  namespace           = "AWS/Lambda"
  metric_name         = each.key
  dimensions          = { FunctionName = aws_lambda_function.this.function_name }
  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching" # no data: nothing failed (silence is watched below)
  alarm_actions       = [aws_sns_topic.alarms.arn]
  ok_actions          = [aws_sns_topic.alarms.arn]
}

# A schedule that stops (its rule disabled or deleted, the function's permission or the
# function gone) raises no error anywhere. These alarm when EventBridge hasn't handed the
# function an event from the rule for alarm_after_hours hours: SuccessfulInvocationAttempts
# counts the handoffs Lambda accepted (both dimension sets, below). An hour with none
# publishes nothing, and CloudWatch fills as few missing points as it can with "breaching"
# (it looks further back for real ones), so FILL makes each such hour a real 0 and the
# alarm goes off after exactly alarm_after_hours empty hours; "breaching" stays for a
# window FILL returns nothing for. Every hour in the window must be empty, so one late
# metric doesn't alarm. After an apply, each is in ALARM until its schedule first runs (the
# OK that follows says it did).
resource "aws_cloudwatch_metric_alarm" "schedule" {
  for_each            = var.schedules
  alarm_name          = "${aws_cloudwatch_event_rule.this[each.key].name}-missed"
  alarm_description   = "No ${each.key} run (${each.value.expression}) reached ${var.function_name} in ${each.value.alarm_after_hours} hours."
  evaluation_periods  = each.value.alarm_after_hours
  datapoints_to_alarm = each.value.alarm_after_hours
  threshold           = 1
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "breaching"
  alarm_actions       = [aws_sns_topic.alarms.arn]
  ok_actions          = [aws_sns_topic.alarms.arn]

  metric_query {
    id          = "runs"
    expression  = "FILL(by_rule, 0) + FILL(by_bus_rule, 0)"
    label       = "Events from ${aws_cloudwatch_event_rule.this[each.key].name} Lambda accepted"
    return_data = true
  }
  # AWS's metric table lists the attempt metrics with EventBusName and RuleName, the older
  # Invocations with RuleName alone for default-bus rules; CloudWatch matches the exact set,
  # and which one AWS publishes is untested here (no account). So both are queried: a set
  # never published adds 0, and one published twice only doubles a count compared with 1.
  dynamic "metric_query" {
    for_each = {
      by_rule     = { RuleName = aws_cloudwatch_event_rule.this[each.key].name }
      by_bus_rule = { EventBusName = "default", RuleName = aws_cloudwatch_event_rule.this[each.key].name }
    }
    content {
      id = metric_query.key
      metric {
        namespace   = "AWS/Events"
        metric_name = "SuccessfulInvocationAttempts"
        dimensions  = metric_query.value
        stat        = "Sum"
        period      = 3600
      }
    }
  }
}

output "function" {
  description = "The function as built: name, bucket, memory, timeout, retries, logs, zip size."
  value = {
    name               = aws_lambda_function.this.function_name
    bronze_uri         = aws_lambda_function.this.environment[0].variables.BRONZE_URI
    retries            = aws_lambda_function_event_invoke_config.this.maximum_retry_attempts
    memory_mb          = aws_lambda_function.this.memory_size
    timeout_s          = aws_lambda_function.this.timeout
    log_retention_days = aws_cloudwatch_log_group.this.retention_in_days
    package_bytes      = data.archive_file.package.output_size
  }
}

output "schedules" {
  description = "Each schedule's expression, the event it sends, and the hours without a run before its alarm."
  value = {
    for k, r in aws_cloudwatch_event_rule.this : k => {
      expression        = r.schedule_expression
      event             = aws_cloudwatch_event_target.this[k].input
      alarm_after_hours = aws_cloudwatch_metric_alarm.schedule[k].evaluation_periods
    }
  }
}

output "alarms" {
  description = "The SNS topic the alarms notify, whether an email is subscribed, and each alarm's name."
  value = {
    topic_arn = aws_sns_topic.alarms.arn
    email     = length(aws_sns_topic_subscription.email) == 1
    function  = { for k, a in aws_cloudwatch_metric_alarm.function : k => a.alarm_name }
    schedules = { for k, a in aws_cloudwatch_metric_alarm.schedule : k => a.alarm_name }
  }
}
