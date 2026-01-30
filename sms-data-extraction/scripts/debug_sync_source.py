import os
import clickhouse_connect
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

# Config
MONGO_URI = os.getenv('MONGO_URI')
MONGO_DB_NAME = os.getenv('MONGO_DB_NAME')
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 8123))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER', 'admin')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD')
CLICKHOUSE_DATABASE = os.getenv('CLICKHOUSE_DATABASE', 'sms_analytics')
CLICKHOUSE_SECURE = os.getenv('CLICKHOUSE_SECURE', 'false').lower() == 'true'

def main():
    print("--- DEBUGGING SOURCE SYNC ---")
    
    # Connect
    print("Connecting to MongoDB...")
    mongo_client = MongoClient(MONGO_URI)
    mongo_db = mongo_client[MONGO_DB_NAME]
    
    print("Connecting to ClickHouse...")
    ch_client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DATABASE,
        secure=CLICKHOUSE_SECURE
    )
    
    # 1. Check ClickHouse for missing sources
    print("\n1. Checking ClickHouse for missing sources...")
    result = ch_client.query("SELECT customer_id, source FROM customers_dim WHERE source IS NULL OR source = '' LIMIT 5")
    rows = result.result_rows
    print(f"Found {len(rows)} sample rows with missing source.")
    
    if not rows:
        print("No missing sources found in ClickHouse! (Maybe it worked?)")
        count_res = ch_client.query("SELECT count() FROM customers_dim WHERE source IS NULL OR source = ''")
        print(f"Total count of missing source: {count_res.first_row[0]}")
        return

    sample_ids = [row[0] for row in rows]
    print(f"Sample IDs: {sample_ids}")
    
    # 2. Check MongoDB for these IDs
    print("\n2. Checking MongoDB for these IDs...")
    for cid in sample_ids:
        # Try finding by customer_id
        doc = mongo_db.customers.find_one({'customer_id': cid})
        if not doc:
            # Try finding by name (as ID)
            doc = mongo_db.customers.find_one({'name': cid})
            
        print(f"ID: {cid}")
        if doc:
            print(f"  Found in MongoDB!")
            print(f"  Source field: '{doc.get('source')}'")
            print(f"  Matched keys: customer_id={doc.get('customer_id')}, name={doc.get('name')}")
        else:
            print(f"  NOT FOUND in MongoDB")

    mongo_client.close()
    ch_client.close()

if __name__ == "__main__":
    main()
