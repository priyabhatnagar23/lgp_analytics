import os
import clickhouse_connect
from dotenv import load_dotenv

load_dotenv()

# ClickHouse connection
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 8123))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER', 'admin')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD')
CLICKHOUSE_DATABASE = os.getenv('CLICKHOUSE_DATABASE', 'sms_analytics')

print("="*80)
print("ADDING PAYMENT MODE & UDF COLUMNS TO CLICKHOUSE")
print("="*80)

# Connect to ClickHouse
print("\nConnecting to ClickHouse...")
client = clickhouse_connect.get_client(
    host=CLICKHOUSE_HOST,
    port=CLICKHOUSE_PORT,
    username=CLICKHOUSE_USER,
    password=CLICKHOUSE_PASSWORD,
    database=CLICKHOUSE_DATABASE
)
print(f" Connected to {CLICKHOUSE_DATABASE}")

# ALTER commands
alter_commands = [
    # Add to customer_payments_fact
    """
    ALTER TABLE customer_payments_fact 
    ADD COLUMN IF NOT EXISTS payment_modes Array(String) DEFAULT []
    """,
    """
    ALTER TABLE customer_payments_fact 
    ADD COLUMN IF NOT EXISTS primary_payment_mode Nullable(String)
    """,
    
    # Add to payment_events
    """
    ALTER TABLE payment_events
    ADD COLUMN IF NOT EXISTS payment_mode Nullable(String)
    """,
    """
    ALTER TABLE payment_events
    ADD COLUMN IF NOT EXISTS udf1 Nullable(String)
    """,
    """
    ALTER TABLE payment_events
    ADD COLUMN IF NOT EXISTS udf2 Nullable(String)
    """,
    """
    ALTER TABLE payment_events
    ADD COLUMN IF NOT EXISTS udf3 Nullable(String)
    """,
    """
    ALTER TABLE payment_events
    ADD COLUMN IF NOT EXISTS udf4 Nullable(String)
    """,
    """
    ALTER TABLE payment_events
    ADD COLUMN IF NOT EXISTS udf5 Nullable(String)
    """,
    
    # Add to payment_mismatches_fact
    """
    ALTER TABLE payment_mismatches_fact
    ADD COLUMN IF NOT EXISTS payment_mode Nullable(String)
    """
]

# Execute each ALTER command
print("\nExecuting ALTER commands...")
for i, cmd in enumerate(alter_commands, 1):
    try:
        client.command(cmd.strip())
        print(f" Command {i}/{len(alter_commands)} executed successfully")
    except Exception as e:
        print(f" Command {i} failed: {e}")
        print(f"  SQL: {cmd.strip()}")

# Verify the schema changes

print("VERIFYING SCHEMA CHANGES")
print("="*80)

tables_to_check = [
    'customer_payments_fact',
    'payment_events', 
    'payment_mismatches_fact'
]

for table in tables_to_check:
    print(f"\n{table}:")
    result = client.query(f"DESCRIBE {table}")
    
    # Filter to show only the new columns
    new_cols = ['payment_modes', 'primary_payment_mode', 'payment_mode', 
                'udf1', 'udf2', 'udf3', 'udf4', 'udf5']
    
    for row in result.result_rows:
        col_name = row[0]
        col_type = row[1]
        if col_name in new_cols:
            print(f"   {col_name:<25} {col_type}")


print("SCHEMA UPDATE COMPLETE")

client.close()