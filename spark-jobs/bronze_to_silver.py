"""
Bronze to Silver ETL Job
Cleanses, validates, and standardizes raw booking data
Uses PySpark on AWS Glue with Apache Iceberg
"""

import sys
from datetime import datetime
from typing import Dict, List
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, when, trim, upper, lower, regexp_replace,
    to_timestamp, to_date, current_timestamp, lit,
    year, month, dayofmonth, coalesce, sha2, concat_ws
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    TimestampType, DateType, BooleanType, IntegerType
)
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BronzeToSilverETL:
    """ETL job to transform Bronze layer data to Silver layer"""
    
    def __init__(self, spark: SparkSession, args: Dict):
        """Initialize ETL job"""
        self.spark = spark
        self.args = args
        self.source_bucket = args['SOURCE_BUCKET']
        self.target_bucket = args['TARGET_BUCKET']
        self.database_name = args['DATABASE_NAME']
        
        logger.info(f"Initialized Bronze to Silver ETL")
        logger.info(f"Source: s3://{self.source_bucket}")
        logger.info(f"Target: s3://{self.target_bucket}")
    
    def read_bronze_bookings(self, partition_date: str = None) -> DataFrame:
        """
        Read raw booking data from Bronze layer
        
        Args:
            partition_date: Specific date partition (YYYY-MM-DD)
        """
        if partition_date:
            path = f"s3://{self.source_bucket}/bookings/date={partition_date}/"
        else:
            path = f"s3://{self.source_bucket}/bookings/"
        
        logger.info(f"Reading from: {path}")
        
        # Read with schema enforcement
        df = self.spark.read \
            .option("mergeSchema", "true") \
            .option("inferSchema", "false") \
            .json(path)
        
        logger.info(f"Read {df.count()} records from Bronze layer")
        return df
    
    def validate_and_cleanse(self, df: DataFrame) -> DataFrame:
        """
        Apply data quality rules and cleansing
        """
        logger.info("Applying validation and cleansing rules")
        
        # Create silver DataFrame with cleansed data
        silver_df = df.select(
            # Primary keys
            trim(upper(col("booking_id"))).alias("booking_id"),
            trim(upper(col("customer_id"))).alias("customer_id"),
            
            # Standardize enums
            lower(trim(col("booking_type"))).alias("booking_type"),
            lower(trim(col("booking_status"))).alias("booking_status"),
            lower(trim(col("booking_channel"))).alias("booking_channel"),
            lower(trim(col("customer_segment"))).alias("customer_segment"),
            lower(trim(col("payment_method"))).alias("payment_method"),
            
            # Dates and timestamps
            to_timestamp(col("booking_date")).alias("booking_date"),
            to_timestamp(col("travel_date")).alias("travel_date"),
            to_timestamp(col("timestamp")).alias("event_timestamp"),
            
            # Location data
            trim(col("origin")).alias("origin"),
            trim(col("destination")).alias("destination"),
            
            # Financial data
            col("booking_amount").cast(DoubleType()).alias("booking_amount"),
            upper(trim(col("currency"))).alias("currency"),
            
            # Metadata
            col("metadata.loyalty_member").cast(BooleanType()).alias("is_loyalty_member"),
            col("metadata.promo_code_used").cast(BooleanType()).alias("promo_code_used"),
            col("metadata.trip_type").alias("trip_type"),
            col("metadata.passengers").cast(IntegerType()).alias("num_passengers"),
            
            # Audit columns
            current_timestamp().alias("processed_at"),
            lit("bronze_to_silver_v1").alias("etl_version")
        )
        
        # Apply business rules and validations
        silver_df = silver_df.where(
            # Remove records with null critical fields
            col("booking_id").isNotNull() &
            col("customer_id").isNotNull() &
            col("booking_date").isNotNull() &
            
            # Valid booking types
            col("booking_type").isin(['flight', 'hotel', 'car_rental']) &
            
            # Valid statuses
            col("booking_status").isin(['confirmed', 'pending', 'cancelled']) &
            
            # Positive amounts
            col("booking_amount") > 0 &
            
            # Valid dates (travel date should be after or equal to booking date)
            col("travel_date") >= col("booking_date")
        )
        
        # Add derived columns
        silver_df = silver_df.withColumn(
            "booking_year", year(col("booking_date"))
        ).withColumn(
            "booking_month", month(col("booking_date"))
        ).withColumn(
            "booking_day", dayofmonth(col("booking_date"))
        ).withColumn(
            # Calculate days until travel
            "days_until_travel",
            (col("travel_date").cast("long") - col("booking_date").cast("long")) / 86400
        ).withColumn(
            # Generate unique record hash for deduplication
            "record_hash",
            sha2(concat_ws("|", 
                col("booking_id"),
                col("customer_id"),
                col("booking_date"),
                col("booking_amount")
            ), 256)
        )
        
        # Standardize currency to USD (simplified - would use actual exchange rates)
        silver_df = silver_df.withColumn(
            "booking_amount_usd",
            when(col("currency") == "USD", col("booking_amount"))
            .when(col("currency") == "EUR", col("booking_amount") * 1.10)
            .when(col("currency") == "GBP", col("booking_amount") * 1.27)
            .when(col("currency") == "JPY", col("booking_amount") * 0.0068)
            .otherwise(col("booking_amount"))
        )
        
        record_count = silver_df.count()
        logger.info(f"After validation: {record_count} valid records")
        
        return silver_df
    
    def deduplicate(self, df: DataFrame) -> DataFrame:
        """
        Remove duplicate records based on record hash
        Keep the latest record based on event_timestamp
        """
        logger.info("Deduplicating records")
        
        from pyspark.sql.window import Window
        from pyspark.sql.functions import row_number
        
        # Define window for deduplication
        window_spec = Window.partitionBy("record_hash") \
            .orderBy(col("event_timestamp").desc())
        
        # Keep only the first record (latest) for each hash
        deduped_df = df.withColumn("row_num", row_number().over(window_spec)) \
            .where(col("row_num") == 1) \
            .drop("row_num")
        
        original_count = df.count()
        final_count = deduped_df.count()
        duplicates_removed = original_count - final_count
        
        logger.info(f"Removed {duplicates_removed} duplicate records")
        
        return deduped_df
    
    def apply_data_quality_checks(self, df: DataFrame) -> Dict:
        """
        Run data quality checks and return metrics
        """
        logger.info("Running data quality checks")
        
        total_records = df.count()
        
        quality_metrics = {
            'total_records': total_records,
            'null_booking_ids': df.where(col("booking_id").isNull()).count(),
            'null_customer_ids': df.where(col("customer_id").isNull()).count(),
            'negative_amounts': df.where(col("booking_amount") <= 0).count(),
            'invalid_dates': df.where(col("travel_date") < col("booking_date")).count(),
            'distinct_bookings': df.select("booking_id").distinct().count(),
            'distinct_customers': df.select("customer_id").distinct().count(),
        }
        
        # Calculate quality score
        quality_issues = sum([
            quality_metrics['null_booking_ids'],
            quality_metrics['null_customer_ids'],
            quality_metrics['negative_amounts'],
            quality_metrics['invalid_dates']
        ])
        
        quality_metrics['quality_score'] = (
            (total_records - quality_issues) / total_records * 100 
            if total_records > 0 else 0
        )
        
        logger.info(f"Data Quality Metrics: {quality_metrics}")
        
        # Fail job if quality is too low
        if quality_metrics['quality_score'] < 90:
            raise ValueError(
                f"Data quality below threshold: {quality_metrics['quality_score']:.2f}%"
            )
        
        return quality_metrics
    
    def write_to_silver(self, df: DataFrame, table_name: str = "bookings"):
        """
        Write to Silver layer using Apache Iceberg format
        """
        logger.info(f"Writing to Silver layer: {table_name}")
        
        output_path = f"s3://{self.target_bucket}/{table_name}/"
        
        # Write as Iceberg table (if available) or Parquet with partitioning
        try:
            # Iceberg write
            df.writeTo(f"{self.database_name}.{table_name}") \
                .using("iceberg") \
                .tableProperty("write.format.default", "parquet") \
                .tableProperty("write.parquet.compression-codec", "snappy") \
                .partitionedBy("booking_year", "booking_month") \
                .createOrReplace()
            
            logger.info("Successfully wrote to Iceberg table")
            
        except Exception as e:
            logger.warning(f"Iceberg write failed, falling back to Parquet: {e}")
            
            # Fallback to Parquet
            df.write \
                .mode("overwrite") \
                .partitionBy("booking_year", "booking_month") \
                .format("parquet") \
                .option("compression", "snappy") \
                .save(output_path)
            
            logger.info("Successfully wrote to Parquet files")
    
    def run(self):
        """Execute the complete ETL pipeline"""
        try:
            logger.info("Starting Bronze to Silver ETL job")
            start_time = datetime.now()
            
            # Step 1: Read from Bronze
            bronze_df = self.read_bronze_bookings()
            
            # Step 2: Validate and cleanse
            silver_df = self.validate_and_cleanse(bronze_df)
            
            # Step 3: Deduplicate
            silver_df = self.deduplicate(silver_df)
            
            # Step 4: Data quality checks
            quality_metrics = self.apply_data_quality_checks(silver_df)
            
            # Step 5: Write to Silver layer
            self.write_to_silver(silver_df)
            
            # Calculate execution time
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            logger.info(f"ETL job completed successfully in {duration:.2f} seconds")
            logger.info(f"Quality Score: {quality_metrics['quality_score']:.2f}%")
            
            return {
                'status': 'SUCCESS',
                'duration_seconds': duration,
                'records_processed': quality_metrics['total_records'],
                'quality_score': quality_metrics['quality_score']
            }
            
        except Exception as e:
            logger.error(f"ETL job failed: {e}")
            raise


def main():
    """Main entry point for Glue job"""
    # Get job parameters
    args = getResolvedOptions(
        sys.argv,
        ['JOB_NAME', 'SOURCE_BUCKET', 'TARGET_BUCKET', 'DATABASE_NAME']
    )
    
    # Initialize Spark and Glue context
    spark = SparkSession.builder \
        .appName("BronzeToSilverETL") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.glue_catalog.warehouse", f"s3://{args['TARGET_BUCKET']}/") \
        .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog") \
        .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
        .getOrCreate()
    
    # Set log level
    spark.sparkContext.setLogLevel("INFO")
    
    # Initialize Glue context and job
    glue_context = GlueContext(spark.sparkContext)
    job = Job(glue_context)
    job.init(args['JOB_NAME'], args)
    
    # Run ETL
    etl = BronzeToSilverETL(spark, args)
    result = etl.run()
    
    # Commit job
    job.commit()
    
    logger.info(f"Job result: {result}")


if __name__ == "__main__":
    main()