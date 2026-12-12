# quake-lake on AWS: the ingest Lambda writes bronze on a schedule; silver is built
# from bronze, and gold's marts exported, by the CLI with the pipeline policy below;
# Athena queries both through Glue tables. Plan only: see the README.

module "bronze" {
  source      = "./modules/bucket"
  name_prefix = "${var.name}-bronze-"
  # Bronze is the only copy of BMKG's snapshots (its feeds forget), so an overwrite or
  # delete stays recoverable for 30 days.
  versioned = true
}

module "silver" {
  source      = "./modules/bucket"
  name_prefix = "${var.name}-silver-"
}

# Gold's marts as Parquet, <mart>/part-0.parquet (`quake-lake export-gold --out s3://<bucket>`).
module "gold" {
  source      = "./modules/bucket"
  name_prefix = "${var.name}-gold-"
}

module "athena_results" {
  source      = "./modules/bucket"
  name_prefix = "${var.name}-athena-"
  expire_days = 7
}

module "ingest" {
  source        = "./modules/ingest"
  function_name = "${var.name}-ingest"
  source_dir    = "${path.root}/../src"
  package_path  = "${path.root}/.build/ingest.zip"
  bronze        = module.bronze # the name and ARN of one bucket, passed together
  schedules = {
    # BMKG's feeds only hold the latest events, so they are polled every hour;
    # USGS once a day: every event it added, revised or deleted in the last 7 days, any
    # origin time. An alarm goes off when BMKG hasn't run for 2 hours, or USGS for 25 (a
    # day plus an hour's slack). BMKG's 2 hours mean one missed run can alarm and clear
    # minutes later, once the next run's metric lands; kept, since a missed BMKG run loses
    # its events for good.
    bmkg = {
      expression        = "rate(1 hour)"
      event             = jsonencode({ sources = ["bmkg"] })
      alarm_after_hours = 2
    }
    usgs = {
      expression        = "cron(0 0 * * ? *)"
      event             = jsonencode({ sources = ["usgs"], days = 7 })
      alarm_after_hours = 25
    }
  }
  alarm_email = var.alarm_email
}

module "catalog" {
  source   = "./modules/catalog"
  database = replace(var.name, "-", "_")
  silver   = module.silver
  gold     = module.gold
  results  = module.athena_results
  # shortcut: Athena only sees these years of silver; widen it before backfilling earlier
  # or before 2035. AWS advises against projection when over half the projected
  # partitions are empty: 109 of these 252 months are, today. Each year more costs
  # 12 more S3 LISTs per query without a year filter.
  silver_years = [2015, 2035]
}

# For whoever builds silver and exports gold (`quake-lake silver`, `quake-lake export-gold
# --out s3://<gold>`, with AWS credentials): read bronze, rewrite silver, write gold's
# marts. Attach it to that user or role.
resource "aws_iam_policy" "pipeline" {
  name        = "${var.name}-pipeline"
  description = "Build quake-lake's silver from bronze and export gold's marts."
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ListLake"
        Effect   = "Allow"
        Action   = "s3:ListBucket"
        Resource = [module.bronze.arn, module.silver.arn]
      },
      {
        Sid      = "ReadBronze"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${module.bronze.arn}/*"
      },
      {
        Sid      = "RewriteSilver"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${module.silver.arn}/*"
      },
      {
        Sid      = "WriteGold"
        Effect   = "Allow"
        Action   = "s3:PutObject"
        Resource = "${module.gold.arn}/*"
      },
    ]
  })
}
