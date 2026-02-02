import boto3
import logging
from io import BytesIO
from typing import Optional, Union
from botocore.exceptions import ClientError
import json

logger = logging.getLogger(__name__)

class S3Manager:
    """Manage S3 operations for the data pipeline."""
    
    def __init__(self, aws_access_key: Optional[str] = None, 
                 aws_secret_key: Optional[str] = None,
                 region: str = 'us-east-1'):
        """
        Initialize S3 manager.
        
        Args:
            aws_access_key: AWS access key (optional, uses credentials chain)
            aws_secret_key: AWS secret key (optional, uses credentials chain)
            region: AWS region
        """
        self.session = boto3.Session(
            aws_access_key_id=aws_access_key,
            aws_secret_access_key=aws_secret_key,
            region_name=region
        )
        self.s3_client = self.session.client('s3')
        self.s3_resource = self.session.resource('s3')
    
    def upload_json(self, data: Union[dict, list], bucket: str, key: str) -> bool:
        """
        Upload JSON data to S3.
        
        Args:
            data: Data to upload (dict or list)
            bucket: S3 bucket name
            key: S3 object key
        
        Returns:
            bool: True if successful
        """
        try:
            json_data = json.dumps(data, indent=2)
            self.s3_client.put_object(
                Bucket=bucket,
                Key=key,
                Body=json_data.encode('utf-8'),
                ContentType='application/json'
            )
            logger.info(f"Uploaded JSON to s3://{bucket}/{key}")
            return True
        except ClientError as e:
            logger.error(f"Failed to upload JSON to S3: {e}")
            return False
    
    def upload_parquet(self, df, bucket: str, key: str) -> bool:
        """
        Upload DataFrame as Parquet to S3.
        
        Args:
            df: Pandas DataFrame
            bucket: S3 bucket name
            key: S3 object key
        
        Returns:
            bool: True if successful
        """
        try:
            # Convert DataFrame to Parquet in memory
            buffer = BytesIO()
            df.to_parquet(buffer, index=False, engine='pyarrow')
            buffer.seek(0)
            
            self.s3_client.put_object(
                Bucket=bucket,
                Key=key,
                Body=buffer.getvalue(),
                ContentType='application/parquet'
            )
            logger.info(f"Uploaded Parquet to s3://{bucket}/{key}")
            return True
        except Exception as e:
            logger.error(f"Failed to upload Parquet to S3: {e}")
            return False
    
    def download_json(self, bucket: str, key: str) -> Optional[dict]:
        """
        Download JSON data from S3.
        
        Args:
            bucket: S3 bucket name
            key: S3 object key
        
        Returns:
            dict: Parsed JSON data, or None if failed
        """
        try:
            response = self.s3_client.get_object(Bucket=bucket, Key=key)
            data = json.loads(response['Body'].read().decode('utf-8'))
            logger.info(f"Downloaded JSON from s3://{bucket}/{key}")
            return data
        except ClientError as e:
            logger.error(f"Failed to download JSON from S3: {e}")
            return None
    
    def list_objects(self, bucket: str, prefix: str = '') -> list:
        """
        List objects in S3 bucket with given prefix.
        
        Args:
            bucket: S3 bucket name
            prefix: Key prefix
        
        Returns:
            list: List of object keys
        """
        try:
            response = self.s3_client.list_objects_v2(
                Bucket=bucket,
                Prefix=prefix
            )
            objects = [obj['Key'] for obj in response.get('Contents', [])]
            return objects
        except ClientError as e:
            logger.error(f"Failed to list objects in S3: {e}")
            return []
    
    def create_bucket_if_not_exists(self, bucket: str) -> bool:
        """
        Create S3 bucket if it doesn't exist.
        
        Args:
            bucket: S3 bucket name
        
        Returns:
            bool: True if bucket exists or was created
        """
        try:
            self.s3_client.head_bucket(Bucket=bucket)
            logger.info(f"Bucket {bucket} already exists")
            return True
        except ClientError:
            try:
                # Bucket doesn't exist, create it
                self.s3_client.create_bucket(Bucket=bucket)
                logger.info(f"Created bucket: {bucket}")
                return True
            except ClientError as e:
                logger.error(f"Failed to create bucket {bucket}: {e}")
                return False
    
    def generate_presigned_url(self, bucket: str, key: str, 
                               expiration: int = 3600) -> Optional[str]:
        """
        Generate a pre-signed URL for S3 object.
        
        Args:
            bucket: S3 bucket name
            key: S3 object key
            expiration: URL expiration in seconds
        
        Returns:
            str: Pre-signed URL, or None if failed
        """
        try:
            url = self.s3_client.generate_presigned_url(
                'get_object',
                Params={'Bucket': bucket, 'Key': key},
                ExpiresIn=expiration
            )
            return url
        except ClientError as e:
            logger.error(f"Failed to generate pre-signed URL: {e}")
            return None