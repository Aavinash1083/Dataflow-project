import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from datetime import datetime

PROJECT_ID = "gcp-python-data-project"
BUCKET = "dataflow-sales-bucket"
INPUT_FILE = f"gs://{BUCKET}/input/daily_sales.csv"
OUTPUT_TABLE = f"{PROJECT_ID}:sales_etl.daily_sales"
REGION = "asia-south1"

class ParseCSV(beam.DoFn):
    def process(self, element):
        fields = element.split(",")
        return [{
            "order_id": int(fields[0]),
            "product": fields[1],
            "price": int(fields[2]),
            "quantity": int(fields[3]),
            "order_date": fields[4],
            "load_timestamp": datetime.utcnow().isoformat()
        }]

pipeline_options = PipelineOptions(
    runner="DirectRunner",  # local test
    project="gcp-python-data-project",
    region="asia-south1",
    temp_location="gs://dataflow-sales-bucket/temp",
    staging_location="gs://dataflow-sales-bucket/staging"
)

with beam.Pipeline(options=pipeline_options) as p:
    (
        p
        | "Read CSV" >> beam.io.ReadFromText(INPUT_FILE, skip_header_lines=1)
        | "Parse CSV" >> beam.ParDo(ParseCSV())
        | "Write to BigQuery" >> beam.io.WriteToBigQuery(
            OUTPUT_TABLE,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            method="FILE_LOADS",
            custom_gcs_temp_location="gs://dataflow-sales-bucket/bq_temp"
        )
    )
