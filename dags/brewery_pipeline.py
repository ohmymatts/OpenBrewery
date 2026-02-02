from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.exceptions import AirflowException
from airflow.models import Variable
from airflow.utils.email import send_email
import requests
import pandas as pd
import json
import logging
from typing import Dict, List, Optional
import os
from io import StringIO
import sys

# Add custom modules to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'scripts'))

# Import custom modules
try:
    from scripts.data_processor import BreweryDataProcessor
    from scripts.data_quality import DataQualityChecker
    from scripts.alerting import send_slack_alert
except ImportError:
    # For development/testing
    pass

# Default arguments
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email': ['admin@example.com'],
    'email_on_failure': True,
    'email_on_retry': True,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'max_active_runs': 1,
}

# DAG definition
dag = DAG(
    'brewery_data_pipeline',
    default_args=default_args,
    description='Pipeline for fetching and processing brewery data',
    schedule_interval='@daily',
    catchup=False,
    tags=['brewery', 'etl', 'data_lake'],
)

def notify_failure(context):
    """Send custom alert on pipeline failure."""
    task_instance = context.get('task_instance')
    dag_id = context.get('dag').dag_id
    task_id = task_instance.task_id
    exception = context.get('exception')
    execution_date = context.get('execution_date')
    
    error_message = f"""
    🚨 Pipeline Failure Alert
    
    DAG: {dag_id}
    Task: {task_id}
    Execution Date: {execution_date}
    Error: {str(exception)}
    
    Please check the Airflow logs for details.
    """
    
    # Log error
    logging.error(error_message)
    
    # Send email (configured in Airflow)
    send_email(
        to=default_args['email'],
        subject=f'Airflow Alert: {dag_id} failed',
        html_content=error_message
    )
    
    # Optional: Send Slack alert
    slack_webhook = Variable.get("slack_webhook_url", default_var=None)
    if slack_webhook:
        try:
            send_slack_alert(slack_webhook, error_message)
        except:
            logging.warning("Failed to send Slack alert")

def extract_brewery_data(**kwargs) -> List[Dict]:
    """
    Extract data from Open Brewery DB API.
    Handles pagination and rate limiting.
    """
    ti = kwargs['ti']
    base_url = "https://api.openbrewerydb.org/v1/breweries"
    all_breweries = []
    page = 1
    per_page = 50
    max_pages = 20  # Safety limit
    
    logging.info("Starting data extraction from Open Brewery DB API")
    
    try:
        while page <= max_pages:
            url = f"{base_url}?page={page}&per_page={per_page}"
            logging.info(f"Fetching page {page}: {url}")
            
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            
            data = response.json()
            
            if not data:
                logging.info(f"No more data on page {page}")
                break
            
            all_breweries.extend(data)
            logging.info(f"Page {page}: Retrieved {len(data)} breweries")
            
            # If we got fewer than per_page, we're probably at the end
            if len(data) < per_page:
                break
                
            page += 1
            
            # Be respectful to the API
            import time
            time.sleep(0.5)
        
        total_breweries = len(all_breweries)
        logging.info(f"Total breweries extracted: {total_breweries}")
        
        if total_breweries == 0:
            raise AirflowException("No data extracted from API")
        
        # Push to XCom for downstream tasks
        ti.xcom_push(key='extracted_data', value=all_breweries)
        ti.xcom_push(key='extraction_timestamp', value=datetime.now().isoformat())
        ti.xcom_push(key='total_records', value=total_breweries)
        
        return all_breweries
        
    except requests.exceptions.RequestException as e:
        logging.error(f"API request failed: {str(e)}")
        raise AirflowException(f"API extraction failed: {str(e)}")
    except json.JSONDecodeError as e:
        logging.error(f"Failed to parse JSON response: {str(e)}")
        raise AirflowException(f"JSON parsing failed: {str(e)}")

def load_to_bronze(**kwargs):
    """
    Load raw data to Bronze layer (S3/local filesystem).
    """
    ti = kwargs['ti']
    execution_date = kwargs['execution_date'].strftime('%Y-%m-%d')
    
    # Get data from XCom
    breweries = ti.xcom_pull(task_ids='extract_data', key='extracted_data')
    extraction_timestamp = ti.xcom_pull(task_ids='extract_data', key='extraction_timestamp')
    
    if not breweries:
        raise AirflowException("No data to load to Bronze layer")
    
    # Create metadata
    metadata = {
        'extraction_timestamp': extraction_timestamp,
        'total_records': len(breweries),
        'execution_date': execution_date,
        'source': 'openbrewerydb_api'
    }
    
    # Prepare data with metadata
    bronze_data = {
        'metadata': metadata,
        'data': breweries
    }
    
    # Convert to JSON string
    json_data = json.dumps(bronze_data, indent=2)
    
    # Determine storage location
    use_s3 = Variable.get("use_s3_storage", default_var=False)
    
    if use_s3:
        # Store in S3
        s3_hook = S3Hook(aws_conn_id='aws_default')
        bucket_name = Variable.get("bronze_bucket_name", default_var='brewery-data-bronze')
        
        # Create S3 path with partitioning
        s3_key = f"brewery_data/bronze/date={execution_date}/breweries_{execution_date}.json"
        
        # Upload to S3
        s3_hook.load_string(
            string_data=json_data,
            key=s3_key,
            bucket_name=bucket_name,
            replace=True
        )
        
        logging.info(f"Data loaded to S3: s3://{bucket_name}/{s3_key}")
        ti.xcom_push(key='bronze_location', value=f"s3://{bucket_name}/{s3_key}")
    
    else:
        # Store locally (for development/testing)
        local_path = f"/tmp/brewery_data/bronze/date={execution_date}"
        os.makedirs(local_path, exist_ok=True)
        
        file_path = os.path.join(local_path, f"breweries_{execution_date}.json")
        
        with open(file_path, 'w') as f:
            f.write(json_data)
        
        logging.info(f"Data loaded locally: {file_path}")
        ti.xcom_push(key='bronze_location', value=file_path)
    
    logging.info(f"Bronze layer loaded with {len(breweries)} records")
    return True

def transform_to_silver(**kwargs):
    """
    Transform data to Silver layer (Parquet format).
    """
    ti = kwargs['ti']
    execution_date = kwargs['execution_date'].strftime('%Y-%m-%d')
    
    # Get bronze data location
    bronze_location = ti.xcom_pull(task_ids='load_bronze', key='bronze_location')
    
    if not bronze_location:
        raise AirflowException("No bronze data location found")
    
    logging.info(f"Loading bronze data from: {bronze_location}")
    
    try:
        # Load data based on location
        if bronze_location.startswith('s3://'):
            # Load from S3
            s3_hook = S3Hook(aws_conn_id='aws_default')
            bucket, key = bronze_location[5:].split('/', 1)
            
            obj = s3_hook.get_key(key=key, bucket_name=bucket)
            bronze_data = json.loads(obj.get()['Body'].read().decode('utf-8'))
        else:
            # Load from local file
            with open(bronze_location, 'r') as f:
                bronze_data = json.load(f)
        
        # Extract breweries data
        breweries = bronze_data['data']
        
        if not breweries:
            raise AirflowException("No breweries data found in bronze layer")
        
        # Convert to DataFrame
        df = pd.DataFrame(breweries)
        
        # Data transformations
        logging.info("Starting data transformations for Silver layer")
        
        # 1. Standardize column names (snake_case)
        df.columns = [col.lower().replace(' ', '_') for col in df.columns]
        
        # 2. Handle missing values
        # Fill missing state with 'unknown'
        if 'state' in df.columns:
            df['state'] = df['state'].fillna('unknown')
        
        # 3. Convert data types
        if 'latitude' in df.columns and 'longitude' in df.columns:
            df['latitude'] = pd.to_numeric(df['latitude'], errors='coerce')
            df['longitude'] = pd.to_numeric(df['longitude'], errors='coerce')
        
        # 4. Add processing metadata
        df['_loaded_at'] = pd.Timestamp.now()
        df['_execution_date'] = execution_date
        
        # 5. Create clean brewery type categories
        if 'brewery_type' in df.columns:
            df['brewery_type'] = df['brewery_type'].str.lower().str.strip()
            df['brewery_type'] = df['brewery_type'].fillna('other')
        
        # Determine storage location
        use_s3 = Variable.get("use_s3_storage", default_var=False)
        
        if use_s3:
            # Save to S3 as Parquet (partitioned by state)
            s3_hook = S3Hook(aws_conn_id='aws_default')
            bucket_name = Variable.get("silver_bucket_name", default_var='brewery-data-silver')
            
            # Convert DataFrame to Parquet in memory
            from io import BytesIO
            parquet_buffer = BytesIO()
            df.to_parquet(parquet_buffer, index=False, engine='pyarrow')
            parquet_buffer.seek(0)
            
            # Upload to S3 (simplified - in production, would partition by state)
            s3_key = f"brewery_data/silver/date={execution_date}/breweries.parquet"
            s3_hook.load_bytes(
                bytes_data=parquet_buffer.read(),
                key=s3_key,
                bucket_name=bucket_name,
                replace=True
            )
            
            silver_location = f"s3://{bucket_name}/{s3_key}"
            logging.info(f"Silver data saved to S3: {silver_location}")
            
        else:
            # Save locally as Parquet (partitioned by state)
            local_path = f"/tmp/brewery_data/silver"
            os.makedirs(local_path, exist_ok=True)
            
            # Save as single file (for simplicity)
            file_path = os.path.join(local_path, f"breweries_{execution_date}.parquet")
            df.to_parquet(file_path, index=False, engine='pyarrow')
            
            silver_location = file_path
            logging.info(f"Silver data saved locally: {silver_location}")
        
        # Store statistics
        ti.xcom_push(key='silver_location', value=silver_location)
        ti.xcom_push(key='silver_row_count', value=len(df))
        ti.xcom_push(key='unique_states', value=df['state'].nunique() if 'state' in df.columns else 0)
        ti.xcom_push(key='unique_types', value=df['brewery_type'].nunique() if 'brewery_type' in df.columns else 0)
        
        logging.info(f"Silver transformation complete. Records: {len(df)}")
        return True
        
    except Exception as e:
        logging.error(f"Silver transformation failed: {str(e)}")
        raise AirflowException(f"Silver transformation failed: {str(e)}")

def aggregate_to_gold(**kwargs):
    """
    Create aggregated view in Gold layer.
    """
    ti = kwargs['ti']
    execution_date = kwargs['execution_date'].strftime('%Y-%m-%d')
    
    # Get silver data location
    silver_location = ti.xcom_pull(task_ids='transform_silver', key='silver_location')
    
    if not silver_location:
        raise AirflowException("No silver data location found")
    
    logging.info(f"Loading silver data from: {silver_location}")
    
    try:
        # Load silver data
        if silver_location.startswith('s3://'):
            # Load from S3
            s3_hook = S3Hook(aws_conn_id='aws_default')
            bucket, key = silver_location[5:].split('/', 1)
            
            # Download to local temp file
            import tempfile
            with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as tmp:
                s3_hook.get_conn().download_file(bucket, key, tmp.name)
                df = pd.read_parquet(tmp.name)
                os.unlink(tmp.name)
        else:
            # Load from local file
            df = pd.read_parquet(silver_location)
        
        # Create aggregated view
        logging.info("Creating aggregated Gold layer")
        
        # Group by brewery type and state
        if 'brewery_type' in df.columns and 'state' in df.columns:
            aggregated = df.groupby(['state', 'brewery_type']).agg({
                'id': 'count',  # Count of breweries
                'name': lambda x: list(x)[:5]  # First 5 brewery names (for reference)
            }).reset_index()
            
            aggregated = aggregated.rename(columns={'id': 'brewery_count'})
            
            # Add metadata
            aggregated['_aggregated_at'] = pd.Timestamp.now()
            aggregated['_execution_date'] = execution_date
            
            # Determine storage location
            use_s3 = Variable.get("use_s3_storage", default_var=False)
            
            if use_s3:
                # Save to S3
                s3_hook = S3Hook(aws_conn_id='aws_default')
                bucket_name = Variable.get("gold_bucket_name", default_var='brewery-data-gold')
                
                # Convert to Parquet in memory
                from io import BytesIO
                parquet_buffer = BytesIO()
                aggregated.to_parquet(parquet_buffer, index=False, engine='pyarrow')
                parquet_buffer.seek(0)
                
                s3_key = f"brewery_data/gold/date={execution_date}/breweries_aggregated.parquet"
                s3_hook.load_bytes(
                    bytes_data=parquet_buffer.read(),
                    key=s3_key,
                    bucket_name=bucket_name,
                    replace=True
                )
                
                gold_location = f"s3://{bucket_name}/{s3_key}"
                logging.info(f"Gold data saved to S3: {gold_location}")
                
            else:
                # Save locally
                local_path = f"/tmp/brewery_data/gold/date={execution_date}"
                os.makedirs(local_path, exist_ok=True)
                
                file_path = os.path.join(local_path, "breweries_aggregated.parquet")
                aggregated.to_parquet(file_path, index=False, engine='pyarrow')
                
                gold_location = file_path
                logging.info(f"Gold data saved locally: {gold_location}")
            
            # Store aggregation statistics
            ti.xcom_push(key='gold_location', value=gold_location)
            ti.xcom_push(key='total_aggregations', value=len(aggregated))
            ti.xcom_push(key='total_breweries_aggregated', value=aggregated['brewery_count'].sum())
            
            logging.info(f"Gold aggregation complete. Total aggregations: {len(aggregated)}")
            return True
        else:
            raise AirflowException("Required columns (brewery_type, state) not found for aggregation")
            
    except Exception as e:
        logging.error(f"Gold aggregation failed: {str(e)}")
        raise AirflowException(f"Gold aggregation failed: {str(e)}")

def data_quality_checks(**kwargs):
    """
    Perform data quality checks on all layers.
    """
    ti = kwargs['ti']
    
    logging.info("Starting data quality checks")
    
    # Collect metrics from all tasks
    extraction_metrics = {
        'total_records': ti.xcom_pull(task_ids='extract_data', key='total_records')
    }
    
    silver_metrics = {
        'row_count': ti.xcom_pull(task_ids='transform_silver', key='silver_row_count'),
        'unique_states': ti.xcom_pull(task_ids='transform_silver', key='unique_states'),
        'unique_types': ti.xcom_pull(task_ids='transform_silver', key='unique_types')
    }
    
    gold_metrics = {
        'total_aggregations': ti.xcom_pull(task_ids='aggregate_gold', key='total_aggregations'),
        'total_breweries': ti.xcom_pull(task_ids='aggregate_gold', key='total_breweries_aggregated')
    }
    
    # Perform checks
    checks_passed = True
    issues = []
    
    # Check 1: Data was extracted
    if not extraction_metrics['total_records'] or extraction_metrics['total_records'] == 0:
        checks_passed = False
        issues.append("No data extracted from API")
    
    # Check 2: Row count consistency (simplified)
    if (extraction_metrics['total_records'] and silver_metrics['row_count'] and 
        extraction_metrics['total_records'] != silver_metrics['row_count']):
        checks_passed = False
        issues.append(f"Row count mismatch: Extraction={extraction_metrics['total_records']}, Silver={silver_metrics['row_count']}")
    
    # Check 3: Silver layer has expected columns
    if silver_metrics['unique_states'] == 0:
        checks_passed = False
        issues.append("No state data found in Silver layer")
    
    # Check 4: Aggregation makes sense
    if (extraction_metrics['total_records'] and gold_metrics['total_breweries'] and 
        extraction_metrics['total_records'] != gold_metrics['total_breweries']):
        checks_passed = False
        issues.append(f"Total brewery count mismatch: Extraction={extraction_metrics['total_records']}, Gold={gold_metrics['total_breweries']}")
    
    # Log results
    if checks_passed:
        logging.info("✅ All data quality checks passed")
        logging.info(f"Extraction: {extraction_metrics['total_records']} records")
        logging.info(f"Silver: {silver_metrics['row_count']} records, {silver_metrics['unique_states']} states")
        logging.info(f"Gold: {gold_metrics['total_aggregations']} aggregations")
    else:
        error_msg = "❌ Data quality checks failed: " + "; ".join(issues)
        logging.error(error_msg)
        
        # Send alert for data quality issues
        slack_webhook = Variable.get("slack_webhook_url", default_var=None)
        if slack_webhook:
            try:
                alert_message = f"Data Quality Alert: {error_msg}"
                send_slack_alert(slack_webhook, alert_message)
            except:
                logging.warning("Failed to send Slack alert for data quality issue")
        
        # We might not want to fail the entire pipeline for data quality issues
        # depending on requirements. Here we just log and continue.
        # To fail: raise AirflowException(error_msg)
    
    ti.xcom_push(key='data_quality_passed', value=checks_passed)
    ti.xcom_push(key='data_quality_issues', value=issues)
    
    return checks_passed

# Define tasks
start_task = DummyOperator(
    task_id='start',
    dag=dag,
)

extract_task = PythonOperator(
    task_id='extract_data',
    python_callable=extract_brewery_data,
    dag=dag,
    on_failure_callback=notify_failure,
)

load_bronze_task = PythonOperator(
    task_id='load_bronze',
    python_callable=load_to_bronze,
    dag=dag,
    on_failure_callback=notify_failure,
)

transform_silver_task = PythonOperator(
    task_id='transform_silver',
    python_callable=transform_to_silver,
    dag=dag,
    on_failure_callback=notify_failure,
)

aggregate_gold_task = PythonOperator(
    task_id='aggregate_gold',
    python_callable=aggregate_to_gold,
    dag=dag,
    on_failure_callback=notify_failure,
)

data_quality_task = PythonOperator(
    task_id='data_quality_checks',
    python_callable=data_quality_checks,
    dag=dag,
)

end_task = DummyOperator(
    task_id='end',
    dag=dag,
)

# Define task dependencies
start_task >> extract_task >> load_bronze_task >> transform_silver_task >> aggregate_gold_task
aggregate_gold_task >> data_quality_task >> end_task