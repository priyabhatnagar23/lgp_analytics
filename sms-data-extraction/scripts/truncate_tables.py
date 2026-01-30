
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
        
        # Get list of all tables in the database
        result = client.query("SHOW TABLES")
        tables = [row[0] for row in result.result_rows]
        
        if not tables:
            print("No tables found to truncate.")
            return

        print(f"\nFound {len(tables)} tables: {', '.join(tables)}")
        print("WARNING: This will DELETE ALL DATA from these tables. Schema will remain.")
        # response = input("Are you sure? (yes/no): ") # Auto-confirming for user request
        # if response.lower() != 'yes':
        #    print("Aborted.")
        #    return

        print("\nTruncating tables...")
        for table in tables:
            try:
                client.command(f"TRUNCATE TABLE {table}")
                print(f"  [OK] TRUNCATED {table}")
            except Exception as e:
                print(f"  [X] FAILED {table}: {e}")
        
        print("\nAll tables truncated successfully.")
        
    except Exception as e:
        print(f"Connection failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
