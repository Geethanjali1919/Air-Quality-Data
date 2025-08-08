import os, json, base64, boto3, math, logging

s3 = boto3.client("s3")
DEST_BUCKET = os.environ["DEST_BUCKET"]
log = logging.getLogger()
log.setLevel(logging.INFO)

def to_float(val):
    """Return float(val) or NaN if val is empty / not a number."""
    try:
        return float(val)
    except ValueError:
        return math.nan          # keeps JSON numeric type but marks missing

def lambda_handler(event, context):
    cleaned = []
    for rec in event["Records"]:
        # payload is a CSV line: station,timestamp,pm25,pm10,no2
        line = base64.b64decode(rec["kinesis"]["data"]).decode().strip()
        parts = line.split(",")
        if len(parts) != 5:
            log.warning("Skipping malformed line: %s", line[:80])
            continue

        station, ts, pm25, pm10, no2 = parts
        cleaned.append({
            "StationID":   station,
            "timestamp": ts,
            "pm25":      to_float(pm25),
            "pm10":      to_float(pm10),
            "no2":       to_float(no2)
        })

    # write even if list is empty so Lambda succeeds and Kinesis checkpoints
    key = f"cleaned/batch-{context.aws_request_id}.json"
    s3.put_object(
        Bucket=DEST_BUCKET,
        Key=key,
        Body=json.dumps(cleaned, default=str).encode()
    )
    log.info("Wrote %d records to %s", len(cleaned), key)
    return {"written": len(cleaned), "s3key": key}
