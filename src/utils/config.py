
# Unity Catalog configuration

CATALOG = "ecommerce_catalog"
SCHEMA = "ecommerce_schema"

# Kafka configuration

KAFKA_TOPIC = "orders"
KAFKA_BOOTSTRAP_SERVER = "dc776ero1t4s739p63tg.any.ap-south-1.mpx.prd.cloud.redpanda.com:9092"

# Delta table names

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_orders"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_orders"

GOLD_SUMMARY_TABLE = f"{CATALOG}.{SCHEMA}.gold_order_summary"
GOLD_PRODUCT_TABLE = f"{CATALOG}.{SCHEMA}.gold_product_metrics"

# Checkpoint configuration

CHECKPOINT_PATH = (
    f"/Volumes/{CATALOG}/{SCHEMA}/"
    "streaming_checkpoints/orders_checkpoint"
)
