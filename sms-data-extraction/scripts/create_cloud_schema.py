"""
Create Schema in Cloud ClickHouse
This safely creates your database and tables in the cloud
"""
import os
import clickhouse_connect
from dotenv import load_dotenv

load_dotenv()

# Cloud ClickHouse connection
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 443))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD')
CLICKHOUSE_DATABASE = os.getenv('CLICKHOUSE_DATABASE', 'sms_analytics')
CLICKHOUSE_SECURE = os.getenv('CLICKHOUSE_SECURE', 'false').lower() == 'true'

print("="*80)
print("CREATING CLOUD CLICKHOUSE SCHEMA")
print("="*80)
print(f"Host: {CLICKHOUSE_HOST}")
print(f"Port: {CLICKHOUSE_PORT}")
print(f"Database: {CLICKHOUSE_DATABASE}")
print(f"Secure: {CLICKHOUSE_SECURE}")
print("="*80)

# Confirm before proceeding
response = input(f"\nCreate database '{CLICKHOUSE_DATABASE}' in cloud? (yes/no): ")
if response.lower() != 'yes':
    print("Aborted.")
    exit()

print("\n[1] Connecting to Cloud ClickHouse...")
client = clickhouse_connect.get_client(
    host=CLICKHOUSE_HOST,
    port=CLICKHOUSE_PORT,
    username=CLICKHOUSE_USER,
    password=CLICKHOUSE_PASSWORD,
    secure=CLICKHOUSE_SECURE
)
print("    ✓ Connected")

# Create database
print(f"\n[2] Creating database '{CLICKHOUSE_DATABASE}'...")
try:
    client.command(f"CREATE DATABASE IF NOT EXISTS {CLICKHOUSE_DATABASE}")
    print("    ✓ Database created/verified")
except Exception as e:
    print(f"    ✗ Error: {e}")
    exit(1)

# Use the database
client.command(f"USE {CLICKHOUSE_DATABASE}")

# Read schema from file
print("\n[3] Creating tables from schema...")
schema_file = '01_schema.sql'

if not os.path.exists(schema_file):
    print(f"    ✗ Schema file '{schema_file}' not found!")
    print("    Please ensure 01_schema.sql is in the current directory")
    exit(1)

with open(schema_file, 'r') as f:
    schema_sql = f.read()

# Split by semicolon and execute each statement
statements = [s.strip() for s in schema_sql.split(';') if s.strip()]

successful = 0
failed = 0

for i, statement in enumerate(statements, 1):
    # Skip USE database and CREATE DATABASE statements
    if statement.upper().startswith('USE ') or statement.upper().startswith('CREATE DATABASE'):
        continue
    
    try:
        client.command(statement)
        successful += 1
        
        # Extract table name for display
        if 'CREATE TABLE' in statement.upper():
            table_name = statement.split('CREATE TABLE')[1].split('(')[0].strip().split()[-1]
            print(f"    ✓ Created: {table_name}")
        elif 'CREATE MATERIALIZED VIEW' in statement.upper():
            view_name = statement.split('CREATE MATERIALIZED VIEW')[1].split('ENGINE')[0].strip().split()[-1]
            print(f"    ✓ Created: {view_name} (materialized view)")
        elif 'CREATE INDEX' in statement.upper():
            print(f"    ✓ Created index")
            
    except Exception as e:
        failed += 1
        print(f"    ✗ Error in statement {i}: {e}")
        if 'already exists' in str(e).lower():
            print(f"      (Table/view already exists - this is OK)")

print(f"\n[4] Schema creation complete")
print(f"    Successful: {successful}")
print(f"    Failed: {failed}")

# Verify tables
print(f"\n[5] Verifying tables in {CLICKHOUSE_DATABASE}...")
result = client.query(f"SHOW TABLES FROM {CLICKHOUSE_DATABASE}")
tables = [row[0] for row in result.result_rows]

print(f"    Found {len(tables)} tables:")
for table in sorted(tables):
    print(f"      - {table}")

expected_tables = [
    'customers_dim',
    'customer_payments_fact',
    'payment_events',
    'payment_mismatches_fact',
    'unidentified_payments_fact'
]

missing = set(expected_tables) - set(tables)
if missing:
    print(f"\n    ⚠ WARNING: Missing tables: {missing}")
else:
    print(f"\n    ✓ All expected tables created!")

client.close()

print("\n" + "="*80)
print("CLOUD SCHEMA SETUP COMPLETE")
print("="*80)
print("\nNext steps:")
print("1. Run: python mongodb_to_clickhouse_sync.py (to sync data)")
print("2. Update Metabase connection to point to cloud")