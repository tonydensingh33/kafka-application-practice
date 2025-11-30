import boto3
import json
import time

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:4566",
    aws_access_key_id="test",
    aws_secret_access_key="test",
    region_name="us-east-1"
)

BUCKET = "tony-bucket"

def write_to_s3(data):
    event_id = data.get("event_id", str(time.time()))
    key = f"events/{event_id}.json"

    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(data)
    )

    print(f"📦 Written to S3: {key}")