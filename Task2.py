import json
import os
from datetime import datetime, timezone
from botocore.exceptions import ClientError
from S3Service import S3Service, S3Error
import requests
from Constants import aws_region, task2_file_prefix, task2_bucket_name, task2_url
import asyncio

class SyncError(Exception):
    """Base exception for sync errors."""

class SourceFetchError(SyncError):
    """Raised when fetching metadata or content from source fails."""

# Default headers to comply with the policy by website
DEFAULT_HEADERS = {
    "User-Agent": "NonProfitSoftwareDevProject/1.0 (+mailto:kawarmridul@gmail.com)",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Encoding": "gzip, deflate",
}

async def fetchAPI(url: str, timeout: int = 30) -> dict:
    req = requests.get(url, headers=DEFAULT_HEADERS, timeout=timeout)
    req.raise_for_status()
    
    # A separate logging of status can be added here for debugging purpose
    return req.json()

async def uploadJsonToS3(bucket: str, prefix: str, data: dict):
    s3Service = S3Service(regionName=aws_region)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    #timestamp = datetime.strftime("%Y%m%dT%H%M%SZ")
    key = f"{prefix.rstrip('/')}/data_{timestamp}.json"
    body = json.dumps(data, indent=None, ensure_ascii=False).encode("utf-8")

    extra_args = {
        "ContentType": "application/json",
        "ServerSideEncryption": "AES256",
    }
    await s3Service.putFileObj(body, bucket, key, extra_args)

#Lambda function for the pipeline. Will upload this code in AWS SDK
async def lambda_Delegate(event, context):
    data = await fetchAPI(task2_url)
    await uploadJsonToS3(task2_bucket_name, task2_file_prefix, data)

    return {
        "statusCode": 200,
        "body": json.dumps({
            "message": "upload successful",
            "bucket": task2_bucket_name,
            "prefix": task2_file_prefix,
            "timestamp": datetime.utcnow().isoformat() + "Z"
        })
    }
async def main():
    url = task2_url

    try:
        data = await fetchAPI(url)
    except requests.RequestException as e:
        resp_obj = getattr(e, "response", None)
        status = getattr(resp_obj, "status_code", None) if resp_obj is not None else None

        if status == 404:
            raise SourceFetchError(f"HEAD failed for {url}: 404 Not Found") from e
        if status is not None:
            raise SourceFetchError(f"HEAD failed for {url}: HTTP {status}") from e
        raise SourceFetchError(f"HEAD failed for {url}: {e}") from e

    try:
        await uploadJsonToS3(task2_bucket_name, task2_file_prefix, data)
    except asyncio.CancelledError:
        raise
    except S3Error as e:
        raise S3Error(f"Failed to upload JSON to s3://{task2_bucket_name}/{task2_file_prefix}: {e}") from e
    except ClientError as e:
        raise RuntimeError(
            f"AWS S3 client error while uploading JSON to s3://{task2_bucket_name}/{task2_file_prefix}: {e}") from e
    except Exception as e:
        raise RuntimeError(
            f"Unexpected error while uploading JSON to s3://{task2_bucket_name}/{task2_file_prefix}: {e}") from e

if __name__ == "__main__":
    asyncio.run(main())
