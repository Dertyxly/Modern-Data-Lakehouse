import logging
import uuid

from extract import generate_raw_orders
from load import load_raw_json_to_bronze

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
)


def run_bronze_ingestion(num_records: int = 15000) -> str:
  """Запускает связку extract -> load и возвращает batch_id прогона."""
  batch_id = uuid.uuid4().hex[:8]
  logging.info(f"Starting ingestion batch_id={batch_id}...")

  raw_records = generate_raw_orders(num_records=num_records)
  load_raw_json_to_bronze(records=raw_records, batch_id=batch_id)

  logging.info(f"Finished ingestion batch_id={batch_id}.")
  return batch_id


if __name__ == "__main__":
  run_bronze_ingestion(num_records=15000)