# AWS Glue Data Catalog and ETL Configuration

# Glue Catalog Database
resource "aws_glue_catalog_database" "travel_insights" {
  name        = var.glue_database_name
  description = "Travel Insights data catalog database"
  
  location_uri = "s3://${aws_s3_bucket.silver_layer.bucket}/"
}

# Glue Crawler for Bronze Layer
resource "aws_glue_crawler" "bronze_crawler" {
  name          = "${local.prefix}-bronze-crawler"
  role          = aws_iam_role.glue_role.arn
  database_name = aws_glue_catalog_database.travel_insights.name

  s3_target {
    path = "s3://${aws_s3_bucket.bronze_layer.bucket}/bookings/"
  }

  s3_target {
    path = "s3://${aws_s3_bucket.bronze_layer.bucket}/customers/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  configuration = jsonencode({
    Version = 1.0
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })

  tags = merge(
    local.common_tags,
    {
      Layer = "Bronze"
    }
  )
}

# Glue Crawler for Silver Layer
resource "aws_glue_crawler" "silver_crawler" {
  name          = "${local.prefix}-silver-crawler"
  role          = aws_iam_role.glue_role.arn
  database_name = aws_glue_catalog_database.travel_insights.name

  s3_target {
    path = "s3://${aws_s3_bucket.silver_layer.bucket}/bookings/"
  }

  s3_target {
    path = "s3://${aws_s3_bucket.silver_layer.bucket}/customers/"
  }

  s3_target {
    path = "s3://${aws_s3_bucket.silver_layer.bucket}/transactions/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  tags = merge(
    local.common_tags,
    {
      Layer = "Silver"
    }
  )
}

# Glue Job: Bronze to Silver Transformation
resource "aws_glue_job" "bronze_to_silver" {
  name     = "${local.prefix}-bronze-to-silver"
  role_arn = aws_iam_role.glue_role.arn

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/glue-jobs/bronze_to_silver.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--enable-metrics"                   = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.logs.bucket}/spark-logs/"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-glue-datacatalog"          = "true"
    "--SOURCE_BUCKET"                    = aws_s3_bucket.bronze_layer.bucket
    "--TARGET_BUCKET"                    = aws_s3_bucket.silver_layer.bucket
    "--DATABASE_NAME"                    = aws_glue_catalog_database.travel_insights.name
    "--TempDir"                          = "s3://${aws_s3_bucket.scripts.bucket}/temp/"
  }

  glue_version      = "4.0"
  max_retries       = 1
  timeout           = 60
  number_of_workers = 5
  worker_type       = "G.1X"

  execution_property {
    max_concurrent_runs = 3
  }

  tags = local.common_tags
}

# Glue Job: Silver to Gold Aggregation
resource "aws_glue_job" "silver_to_gold" {
  name     = "${local.prefix}-silver-to-gold"
  role_arn = aws_iam_role.glue_role.arn

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/glue-jobs/silver_to_gold.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--enable-metrics"                   = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.logs.bucket}/spark-logs/"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-glue-datacatalog"          = "true"
    "--SOURCE_BUCKET"                    = aws_s3_bucket.silver_layer.bucket
    "--TARGET_BUCKET"                    = aws_s3_bucket.gold_layer.bucket
    "--DATABASE_NAME"                    = aws_glue_catalog_database.travel_insights.name
    "--TempDir"                          = "s3://${aws_s3_bucket.scripts.bucket}/temp/"
  }

  glue_version      = "4.0"
  max_retries       = 1
  timeout           = 90
  number_of_workers = 10
  worker_type       = "G.2X"

  execution_property {
    max_concurrent_runs = 2
  }

  tags = local.common_tags
}

# Glue Job: Streaming Kinesis Processor
resource "aws_glue_job" "kinesis_processor" {
  name     = "${local.prefix}-kinesis-processor"
  role_arn = aws_iam_role.glue_role.arn

  command {
    name            = "gluestreaming"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/glue-jobs/streaming_processor.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-metrics"                   = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.logs.bucket}/spark-logs/"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-glue-datacatalog"          = "true"
    "--STREAM_NAME"                      = aws_kinesis_stream.booking_events.name
    "--TARGET_BUCKET"                    = aws_s3_bucket.bronze_layer.bucket
    "--CHECKPOINT_LOCATION"              = "s3://${aws_s3_bucket.scripts.bucket}/checkpoints/kinesis/"
    "--DATABASE_NAME"                    = aws_glue_catalog_database.travel_insights.name
  }

  glue_version      = "4.0"
  max_retries       = 0
  timeout           = 2880 # 48 hours for streaming
  number_of_workers = 3
  worker_type       = "G.1X"

  execution_property {
    max_concurrent_runs = 1
  }

  tags = merge(
    local.common_tags,
    {
      JobType = "Streaming"
    }
  )
}

# Glue Connection for PostgreSQL (if needed)
resource "aws_glue_connection" "postgres" {
  name = "${local.prefix}-postgres-connection"

  connection_properties = {
    JDBC_CONNECTION_URL = "jdbc:postgresql://<rds-endpoint>:5432/traveldb"
    USERNAME            = "<username>"
    PASSWORD            = "<password>"
  }

  physical_connection_requirements {
    availability_zone      = "us-east-1a"
    security_group_id_list = []  # Add security group IDs
    subnet_id              = ""  # Add subnet ID
  }
}

# Glue Data Quality Ruleset
resource "aws_glue_data_quality_ruleset" "booking_quality" {
  name        = "${local.prefix}-booking-quality-rules"
  description = "Data quality rules for booking data"
  ruleset     = <<-RULES
    Rules = [
      RowCount > 0,
      IsComplete "booking_id",
      IsComplete "customer_id",
      IsComplete "booking_date",
      IsUnique "booking_id",
      ColumnValues "booking_status" in ["confirmed", "pending", "cancelled"],
      ColumnValues "booking_amount" >= 0
    ]
  RULES

  target_table {
    database_name = aws_glue_catalog_database.travel_insights.name
    table_name    = "bookings"
  }

  tags = local.common_tags
}
