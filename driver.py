import csv, boto3, time, itertools
kinesis = boto3.client("kinesis")
STREAM = "air-quality-stream"          # same name I created earlier

def iter_rows():
    with open("station_hour.csv") as f:
        rdr = csv.DictReader(f)
        for row in rdr:          # loop forever
            yield row

rows = iter_rows()
for factor in [1, 5, 10, 20, 50]:            # step‑up load test
    rps = 25 * factor                        # records‑per‑second
    print(f"\nPumping {rps} msg/s for 60 s …")
    for _ in range(60 * rps):
        try:
            row = next(rows)
        except StopIteration:                # rewind file if we finish
            rows = iter_rows(); row = next(rows)
        payload = ",".join([
            row["StationID"],                  
            row["Datetime"],                 
            row["PM2.5"], row["PM10"], row["NO2"]
        ])
        kinesis.put_record(
            StreamName=STREAM,
            Data=payload.encode(),
            PartitionKey="pk"
        )
        time.sleep(1 / rps)
