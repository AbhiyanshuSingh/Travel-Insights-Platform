"""
Daily Booking Pipeline DAG
Orchestrates the end-to-end data pipeline for travel booking analytics
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.sensors.glue import GlueJobSensor
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable
import logging

logger = logging.getLogger(__name__)

# Configuration from Airflow Variables
AWS_REGION = Variable.get("aws_region", default_var="us-east-1")
ENVIRONMENT = Variable.get("environment", default_var="dev")
GLUE_ROLE = Variable.get("glue_iam_role")
S3_BRONZE_BUCKET = Variable.get("s3_bronze_bucket")
S3_SILVER_BUCKET = Variable.get("s3_silver_bucket")
S3_GOLD_BUCKET = Variable.get("s3_gold_bucket")
GLUE_DATABASE = Variable.get("glue_database", default_var="travel_insights_db")

# Default arguments for the DAG
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email': ['data-alerts@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2),
}

# DAG definition
dag = DAG(
    'daily_booking_pipeline',
    default_args=default_args,
    description='Daily ETL pipeline for travel booking data',
    schedule_interval='0 2 * * *',  # Run at 2 AM daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['etl', 'bookings', 'daily', 'production'],
)


def validate_data_freshness(**context):
    """
    Check if new data is available in Bronze layer
    """
    import boto3
    from datetime import datetime, timedelta
    
    execution_date = context['execution_date']
    s3_client = boto3.client('s3', region_name=AWS_REGION)
    
    # Check for files from yesterday
    yesterday = execution_date - timedelta(days=1)
    prefix = f"bookings/date={yesterday.strftime('%Y-%m-%d')}/"
    
    logger.info(f"Checking for data in: s3://{S3_BRONZE_BUCKET}/{prefix}")
    
    response = s3_client.list_objects_v2(
        Bucket=S3_BRONZE_BUCKET,
        Prefix=prefix,
        MaxKeys=1
    )
    
    if 'Contents' not in response or len(response['Contents']) == 0:
        raise ValueError(f"No data found for {yesterday.strftime('%Y-%m-%d')}")
    
    logger.info(f"Data validation passed: Found {response['KeyCount']} files")
    return True


def publish_metrics(**context):
    """
    Publish pipeline metrics to CloudWatch
    """
    import boto3
    
    cloudwatch = boto3.client('cloudwatch', region_name=AWS_REGION)
    execution_date = context['execution_date']
    
    # Get task instance metrics
    ti = context['task_instance']
    
    # Example metrics (would be pulled from XCom in real implementation)
    metrics = [
        {
            'MetricName': 'PipelineExecutionSuccess',
            'Value': 1,
            'Unit': 'Count',
            'Timestamp': datetime.now()
        },
        {
            'MetricName': 'PipelineDuration',
            'Value': 3600,  # Would calculate actual duration
            'Unit': 'Seconds',
            'Timestamp': datetime.now()
        }
    ]
    
    for metric in metrics:
        cloudwatch.put_metric_data(
            Namespace=f'TravelInsights/{ENVIRONMENT}',
            MetricData=[{
                **metric,
                'Dimensions': [
                    {'Name': 'Pipeline', 'Value': 'DailyBookingPipeline'},
                    {'Name': 'Environment', 'Value': ENVIRONMENT}
                ]
            }]
        )
    
    logger.info("Metrics published to CloudWatch")


# Start of pipeline
with dag:
    
    start = DummyOperator(
        task_id='start_pipeline',
        doc_md="""
        # Daily Booking Pipeline Start
        This pipeline processes travel booking data through Bronze -> Silver -> Gold layers
        """
    )
    
    # Data validation
    validate_data = PythonOperator(
        task_id='validate_data_freshness',
        python_callable=validate_data_freshness,
        provide_context=True,
        doc_md="Validates that fresh data is available in Bronze layer"
    )
    
    # Bronze layer processing
    with TaskGroup(group_id='bronze_layer_processing') as bronze_processing:
        
        crawl_bronze = GlueCrawlerOperator(
            task_id='crawl_bronze_data',
            config={'Name': f'travel-insights-{ENVIRONMENT}-bronze-crawler'},
            region_name=AWS_REGION,
            wait_for_completion=True,
            doc_md="Crawl Bronze layer to update Glue Data Catalog"
        )
    
    # Silver layer transformation
    with TaskGroup(group_id='silver_layer_transformation') as silver_transformation:
        
        run_bronze_to_silver = GlueJobOperator(
            task_id='run_bronze_to_silver_etl',
            job_name=f'travel-insights-{ENVIRONMENT}-bronze-to-silver',
            region_name=AWS_REGION,
            script_args={
                '--SOURCE_BUCKET': S3_BRONZE_BUCKET,
                '--TARGET_BUCKET': S3_SILVER_BUCKET,
                '--DATABASE_NAME': GLUE_DATABASE,
                '--execution_date': '{{ ds }}'
            },
            wait_for_completion=True,
            deferrable=False,
            doc_md="""
            # Bronze to Silver Transformation
            - Cleanses and validates data
            - Applies business rules
            - Removes duplicates
            - Standardizes formats
            """
        )
        
        crawl_silver = GlueCrawlerOperator(
            task_id='crawl_silver_data',
            config={'Name': f'travel-insights-{ENVIRONMENT}-silver-crawler'},
            region_name=AWS_REGION,
            wait_for_completion=True,
            doc_md="Update Glue catalog with Silver layer tables"
        )
        
        # Quality checks on Silver data
        run_silver_quality_checks = AthenaOperator(
            task_id='run_silver_quality_checks',
            query="""
                SELECT 
                    COUNT(*) as total_records,
                    COUNT(DISTINCT booking_id) as unique_bookings,
                    SUM(CASE WHEN booking_amount <= 0 THEN 1 ELSE 0 END) as invalid_amounts,
                    SUM(CASE WHEN booking_id IS NULL THEN 1 ELSE 0 END) as null_booking_ids
                FROM {{ params.database }}.bookings
                WHERE booking_year = YEAR(DATE '{{ ds }}')
                    AND booking_month = MONTH(DATE '{{ ds }}')
            """,
            params={'database': GLUE_DATABASE},
            database=GLUE_DATABASE,
            output_location=f's3://{S3_SILVER_BUCKET}/athena-results/',
            aws_conn_id='aws_default',
            doc_md="Run SQL-based quality checks on Silver layer data"
        )
        
        run_bronze_to_silver >> crawl_silver >> run_silver_quality_checks
    
    # Gold layer aggregation
    with TaskGroup(group_id='gold_layer_aggregation') as gold_aggregation:
        
        run_silver_to_gold = GlueJobOperator(
            task_id='run_silver_to_gold_aggregation',
            job_name=f'travel-insights-{ENVIRONMENT}-silver-to-gold',
            region_name=AWS_REGION,
            script_args={
                '--SOURCE_BUCKET': S3_SILVER_BUCKET,
                '--TARGET_BUCKET': S3_GOLD_BUCKET,
                '--DATABASE_NAME': GLUE_DATABASE,
                '--execution_date': '{{ ds }}'
            },
            wait_for_completion=True,
            doc_md="""
            # Silver to Gold Aggregation
            Creates business-ready aggregated tables:
            - Daily booking metrics
            - Customer analytics
            - Revenue reports
            """
        )
        
        create_gold_views = AthenaOperator(
            task_id='create_analytical_views',
            query="""
                CREATE OR REPLACE VIEW {{ params.database }}.daily_booking_summary AS
                SELECT 
                    booking_date,
                    booking_type,
                    customer_segment,
                    COUNT(DISTINCT booking_id) as total_bookings,
                    COUNT(DISTINCT customer_id) as unique_customers,
                    SUM(booking_amount_usd) as total_revenue_usd,
                    AVG(booking_amount_usd) as avg_booking_value_usd
                FROM {{ params.database }}.bookings
                GROUP BY booking_date, booking_type, customer_segment
            """,
            params={'database': GLUE_DATABASE},
            database=GLUE_DATABASE,
            output_location=f's3://{S3_GOLD_BUCKET}/athena-results/',
            aws_conn_id='aws_default',
            doc_md="Create analytical views for business users"
        )
        
        run_silver_to_gold >> create_gold_views
    
    # Publish metrics and notifications
    publish_pipeline_metrics = PythonOperator(
        task_id='publish_metrics',
        python_callable=publish_metrics,
        provide_context=True,
        doc_md="Publish pipeline execution metrics to CloudWatch"
    )
    
    end = DummyOperator(
        task_id='end_pipeline',
        doc_md="Pipeline execution completed successfully"
    )
    
    # Define task dependencies
    start >> validate_data >> bronze_processing
    bronze_processing >> silver_transformation
    silver_transformation >> gold_aggregation
    gold_aggregation >> publish_pipeline_metrics >> end