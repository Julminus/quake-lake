output "buckets" {
  description = "Bucket names: BRONZE_URI is s3://<bronze>, SILVER_URI s3://<silver>."
  value = {
    bronze         = module.bronze.bucket
    silver         = module.silver.bucket
    gold           = module.gold.bucket
    athena_results = module.athena_results.bucket
  }
}

output "ingest" {
  description = "The ingest Lambda (aws lambda invoke --function-name <function.name> out.json), its schedules, and its alarms' SNS topic (subscribe to alarms.topic_arn, or set alarm_email)."
  value = {
    function  = module.ingest.function
    schedules = module.ingest.schedules
    alarms    = module.ingest.alarms
  }
}

output "athena" {
  description = "Where to query: database.silver_events and gold's marts (database.<mart>) in this workgroup."
  value       = module.catalog.athena
}

output "retention" {
  description = "Per bucket: old versions kept, and days until objects expire."
  value = {
    bronze         = module.bronze.retention
    silver         = module.silver.retention
    gold           = module.gold.retention
    athena_results = module.athena_results.retention
  }
}

output "policies" {
  description = "IAM policies to attach: pipeline (build silver, export gold), query (Athena over both)."
  value = {
    pipeline = aws_iam_policy.pipeline.arn
    query    = module.catalog.query_policy_arn
  }
}
