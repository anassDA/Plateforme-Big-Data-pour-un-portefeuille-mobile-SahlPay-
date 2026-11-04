import io
from minio import Minio
import os

def init_minio():
    client = Minio(
        "localhost:9000",
        access_key="minioadmin",
        secret_key="minioadmin",
        secure=False
    )

    bucket_name = "lake"
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
        print(f"[✓] Bucket '{bucket_name}' created successfully!")
    else:
        print(f"[i] Bucket '{bucket_name}' already exists.")

    # Create folder prefixes requested in specification
    folders = [
        "bronze/history/",
        "bronze/transactions_raw/",
        "silver/transactions_history/",
        "silver/transactions_clean/",
        "gold/kpi_city_10min/",
        "gold/graph_analysis/",
        "checkpoints/"
    ]

    for folder in folders:
        empty_data = io.BytesIO(b"")
        client.put_object(bucket_name, folder + ".keep", empty_data, 0)
        print(f" -> Initialized path: lake/{folder}")

    # Upload transactions_history.jsonl
    history_file = "C:/Users/DADAA/Desktop/BigData/data/transactions_history.jsonl"
    if os.path.exists(history_file):
        client.fput_object(
            bucket_name, 
            "bronze/history/transactions_history.jsonl", 
            history_file
        )
        print(f"[✓] Uploaded transactions_history.jsonl to lake/bronze/history/")

    # Upload merchants.json
    merchants_file = "C:/Users/DADAA/Desktop/BigData/data/merchants.json"
    if os.path.exists(merchants_file):
        client.fput_object(
            bucket_name, 
            "bronze/merchants.json", 
            merchants_file
        )
        print(f"[✓] Uploaded merchants.json to lake/bronze/")

    print("\n[✓] MinIO Data Lake initialization complete!")

if __name__ == "__main__":
    init_minio()
