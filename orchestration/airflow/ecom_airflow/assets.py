"""Data-aware scheduling: DAGs downstream of the medallion run trigger on these Assets."""
from airflow.sdk import Asset

SILVER_EVENTS = Asset("s3a://lakehouse/silver/events")
# Location dbt writes Gold to (macros/gold_location.sql). Not a trino:// URI: the Trino
# provider rejects trino:// assets that do not name catalog/schema/TABLE.
GOLD_MARTS = Asset("s3a://lakehouse/gold")
ML_RECS = Asset("s3a://lakehouse/ml/user_recs")
