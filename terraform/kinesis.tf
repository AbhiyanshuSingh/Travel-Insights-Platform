# AWS Kinesis Data Streams Configuration

# Kinesis Stream for Real-time Booking Events
resource "aws_kinesis_stream" "booking_events" {
  name             = "${local.prefix}-booking-events"
  shard_count      = var.kinesis_shard_count
  retention_period = var.kinesis_retention_hours

  shard_level_metrics = [
    "IncomingBytes",
    "IncomingRecords",
    "OutgoingBytes",
    "OutgoingRecords",
    "WriteProvisionedThroughputExceeded",
    "ReadProvisionedThroughputExceeded",
    "IteratorAgeMilliseconds"
  ]

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  encryption_type = "KMS"
  kms_key_id      = aws_kms_key.kinesis.id

  tags = merge(
    local.common_tags,
    {
      DataType = "BookingEvents"
    }
  )
}

# Kinesis Stream for User Activity Events
resource "aws_kinesis_stream" "user_activity" {
  name             = "${local.prefix}-user-activity"
  shard_count      = var.kinesis_shard_count
  retention_period = var.kinesis_retention_hours

  shard_level_metrics = [
    "IncomingBytes",
    "IncomingRecords",
    "OutgoingBytes",
    "OutgoingRecords"
  ]

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  encryption_type = "KMS"
  kms_key_id      = aws_kms_key.kinesis.id

  tags = merge(
    local.common_tags,
    {
      DataType = "UserActivity"
    }
  )
}

# KMS Key for Kinesis Encryption
resource "aws_kms_key" "kinesis" {
  description             = "KMS key for Kinesis stream encryption"
  deletion_window_in_days = 10
  enable_key_rotation     = true

  tags = local.common_tags
}

resource "aws_kms_alias" "kinesis" {
  name          = "alias/${local.prefix}-kinesis"
  target_key_id = aws_kms_key.kinesis.key_id
}

# Kinesis Firehose Delivery Stream to S3
resource "aws_kinesis_firehose_delivery_stream" "booking_to_s3" {
  name        = "${local.prefix}-booking-firehose"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.booking_events.arn
    role_arn           = aws_iam_role.firehose_role.arn
  }

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose_role.arn
    bucket_arn          = aws_s3_bucket.bronze_layer.arn
    prefix              = "firehose/bookings/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/"
    error_output_prefix = "firehose-errors/bookings/"
    
    buffering_size     = 128  # MB
    buffering_interval = 300  # seconds

    compression_format = "GZIP"

    data_format_conversion_configuration {
      input_format_configuration {
        deserializer {
          open_x_json_ser_de {}
        }
      }

      output_format_configuration {
        serializer {
          parquet_ser_de {
            compression = "SNAPPY"
          }
        }
      }

      schema_configuration {
        database_name = aws_glue_catalog_database.travel_insights.name
        table_name    = "bookings"
        role_arn      = aws_iam_role.firehose_role.arn
      }
    }

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose.name
      log_stream_name = "bookings"
    }

    processing_configuration {
      enabled = true

      processors {
        type = "Lambda"

        parameters {
          parameter_name  = "LambdaArn"
          parameter_value = aws_lambda_function.data_transformer.arn
        }
      }
    }
  }

  tags = local.common_tags
}

# Lambda Function for Data Transformation
resource "aws_lambda_function" "data_transformer" {
  filename      = "lambda/data_transformer.zip"
  function_name = "${local.prefix}-firehose-transformer"
  role          = aws_iam_role.lambda_role.arn
  handler       = "index.handler"
  runtime       = "python3.11"
  timeout       = 60
  memory_size   = 256

  environment {
    variables = {
      ENVIRONMENT = var.environment
    }
  }

  tags = local.common_tags
}

# CloudWatch Log Group for Firehose
resource "aws_cloudwatch_log_group" "firehose" {
  name              = "/aws/kinesisfirehose/${local.prefix}"
  retention_in_days = 7

  tags = local.common_tags
}

# CloudWatch Log Stream
resource "aws_cloudwatch_log_stream" "firehose_bookings" {
  name           = "bookings"
  log_group_name = aws_cloudwatch_log_group.firehose.name
}

# CloudWatch Alarms for Kinesis
resource "aws_cloudwatch_metric_alarm" "kinesis_iterator_age" {
  count               = var.enable_cloudwatch_alarms ? 1 : 0
  alarm_name          = "${local.prefix}-kinesis-high-iterator-age"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "GetRecords.IteratorAgeMilliseconds"
  namespace           = "AWS/Kinesis"
  period              = 300
  statistic           = "Maximum"
  threshold           = 60000  # 1 minute
  alarm_description   = "Kinesis stream processing is falling behind"
  alarm_actions       = [aws_sns_topic.alerts[0].arn]

  dimensions = {
    StreamName = aws_kinesis_stream.booking_events.name
  }

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "kinesis_throttling" {
  count               = var.enable_cloudwatch_alarms ? 1 : 0
  alarm_name          = "${local.prefix}-kinesis-write-throttling"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "WriteProvisionedThroughputExceeded"
  namespace           = "AWS/Kinesis"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Kinesis stream is experiencing write throttling"
  alarm_actions       = [aws_sns_topic.alerts[0].arn]

  dimensions = {
    StreamName = aws_kinesis_stream.booking_events.name
  }

  tags = local.common_tags
}

# SNS Topic for Alarms
resource "aws_sns_topic" "alerts" {
  count = var.enable_cloudwatch_alarms ? 1 : 0
  name  = "${local.prefix}-alerts"

  tags = local.common_tags
}

resource "aws_sns_topic_subscription" "alerts_email" {
  count     = var.enable_cloudwatch_alarms ? 1 : 0
  topic_arn = aws_sns_topic.alerts[0].arn
  protocol  = "email"
  endpoint  = var.alarm_email
}
