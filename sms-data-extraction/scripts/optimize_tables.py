
import os
import sys
import clickhouse_connect
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# ClickHouse config
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 8123))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER', 'admin')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD')
CLICKHOUSE_DATABASE = os.getenv('CLICKHOUSE_DATABASE', 'sms_analytics')
CLICKHOUSE_SECURE = os.getenv('CLICKHOUSE_SECURE', 'false').lower() == 'true'

def main():
    print(f"Connecting to {CLICKHOUSE_DATABASE} at {CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}...")
    
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
            database=CLICKHOUSE_DATABASE,
            secure=CLICKHOUSE_SECURE
        )
        
        # Tables that support OPTIMIZE FINAL (ReplacingMergeTree)
        dedup_tables = [
            'customers_dim', 
            'payment_mismatches_fact', 
            'unidentified_payments_fact',
            'customer_payments_fact' # If exists
        ]
        
        print("\nRunning OPTIMIZE TABLE ... FINAL to remove duplicates:")
        print("=" * 60)
        print(f"{'Table':<30} | {'Before':<10} | {'After':<10} | {'Status'}")
        print("-" * 60)
        
        for table in dedup_tables:
            try:
                # Check if table exists
                exists = client.query(f"EXISTS TABLE {table}").first_row[0]
                if not exists:
                    continue
                
                # Count before
                count_before = client.query(f"SELECT count() FROM {table}").first_row[0]
                
                # Optimize
                client.command(f"OPTIMIZE TABLE {table} FINAL")
                
                # Count after
                count_after = client.query(f"SELECT count() FROM {table}").first_row[0]
                
                print(f"{table:<30} | {count_before:<10} | {count_after:<10} | [OK] Optimized")
                
            except Exception as e:
                print(f"{table:<30} | {'-':<10} | {'-':<10} | [X] Error: {e}")

        # Check payment_events (MergeTree)
        print("\nChecking payment_events (MergeTree - cannot use OPTIMIZE FINAL for logical dedup):")
        if client.query("EXISTS TABLE payment_events").first_row[0]:
            count = client.query("SELECT count() FROM payment_events").first_row[0]
            print(f"  payment_events count: {count}")
            print("  Note: If this count is higher than expected, you may need to TRUNCATE and RE-SYNC")
            print("  Query: TRUNCATE TABLE payment_events;")
        
        print("\n Done.")
        
    except Exception as e:
        print(f"Connection failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
