"""
Unified ClickHouse Schema Manager
==================================
This script contains the complete, up-to-date schema definition
and can create/update it anywhere (local or cloud).

Run this instead of separate SQL files and ALTER scripts.
"""
import os
import sys
import clickhouse_connect
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()

# ClickHouse connection
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 8123))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER', 'admin')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD')
CLICKHOUSE_DATABASE = os.getenv('CLICKHOUSE_DATABASE', 'sms_analytics')
CLICKHOUSE_SECURE = os.getenv('CLICKHOUSE_SECURE', 'false').lower() == 'true'

class ClickHouseSchemaManager:
    """
    Centralized schema management for ClickHouse
    All table definitions in one place with version control
    """
    
    # Schema version for tracking
    SCHEMA_VERSION = "2.0.1"
    SCHEMA_DATE = "2026-01-21"
    
    def __init__(self):
        self.client = None
        self.database = CLICKHOUSE_DATABASE
        
    def connect(self):
        """Connect to ClickHouse"""
        print(f"\n[1] Connecting to ClickHouse...")
        print(f"    Host: {CLICKHOUSE_HOST}")
        print(f"    Port: {CLICKHOUSE_PORT}")
        print(f"    Database: {self.database}")
        print(f"    Secure: {CLICKHOUSE_SECURE}")
        
        try:
            self.client = clickhouse_connect.get_client(
                host=CLICKHOUSE_HOST,
                port=CLICKHOUSE_PORT,
                username=CLICKHOUSE_USER,
                password=CLICKHOUSE_PASSWORD,
                secure=CLICKHOUSE_SECURE
            )
            
            # Test connection
            version = self.client.query("SELECT version()").first_row[0]
            print(f"    ✓ Connected! ClickHouse version: {version}")
            return True
            
        except Exception as e:
            print(f"    ✗ Connection failed: {e}")
            return False
    
    def create_database(self):
        """Create database if it doesn't exist"""
        print(f"\n[2] Creating database '{self.database}'...")
        try:
            self.client.command(f"CREATE DATABASE IF NOT EXISTS {self.database}")
            self.client.command(f"USE {self.database}")
            print(f"    ✓ Database ready")
            return True
        except Exception as e:
            print(f"    ✗ Failed: {e}")
            return False
    
    def get_complete_schema(self):
        """
        Returns the COMPLETE, UP-TO-DATE schema definition
        This is the single source of truth
        """
        return {
            # ===== DIMENSION TABLE: Customers =====
            'customers_dim': """
                CREATE TABLE IF NOT EXISTS customers_dim
                (
                    customer_id String,
                    customer_name Nullable(String),
                    email Nullable(String),
                    phone Nullable(String),
                    auth_id Nullable(String),
                    subscription_status Nullable(String),
                    plan Nullable(String),
                    source Nullable(String),
                    
                    -- Metadata
                    created_at DateTime DEFAULT now(),
                    updated_at DateTime DEFAULT now(),
                    extracted_at DateTime
                )
                ENGINE = ReplacingMergeTree(updated_at)
                PRIMARY KEY (customer_id)
                ORDER BY (customer_id)
            """,
            
            # ===== FACT TABLE: Customer Payments =====
            'customer_payments_fact': """
                CREATE TABLE IF NOT EXISTS customer_payments_fact
                (
                    -- Keys
                    customer_id String,
                    reconciliation_date Date DEFAULT toDate(now()),
                    
                    -- Customer Info (denormalized)
                    customer_name Nullable(String),
                    email Nullable(String),
                    phone Nullable(String),
                    subscription_status Nullable(String),
                    plan Nullable(String),
                    
                    -- Customer Identification
                    primary_identification_method Nullable(String),
                    identification_methods Array(String),
                    source_collections Array(String),
                    
                    -- Payment Aggregates
                    total_payments UInt32 DEFAULT 0,
                    successful_payments UInt32 DEFAULT 0,
                    failed_payments UInt32 DEFAULT 0,
                    total_amount_paid Decimal(18, 2) DEFAULT 0,
                    mismatched_payments UInt32 DEFAULT 0,
                    
                    -- Payment Modes (NEW)
                    payment_modes Array(String),
                    primary_payment_mode Nullable(String),
                    
                    -- Transaction IDs
                    transaction_ids Array(String),
                    
                    -- Flags
                    has_payments UInt8 DEFAULT 0,
                    has_mismatches UInt8 DEFAULT 0,
                    
                    -- Metadata
                    reconciled_at DateTime,
                    inserted_at DateTime DEFAULT now()
                )
                ENGINE = ReplacingMergeTree(inserted_at)
                PARTITION BY toYYYYMM(reconciliation_date)
                PRIMARY KEY (customer_id, reconciliation_date)
                ORDER BY (customer_id, reconciliation_date)
            """,
            
            # ===== FACT TABLE: Payment Events =====
            'payment_events': """
                CREATE TABLE IF NOT EXISTS payment_events
                (
                    -- Primary Keys
                    transaction_id String,
                    event_type Enum8('intent' = 1, 'frontend_success' = 2, 'frontend_failure' = 3, 'backend_success' = 4, 'backend_failure' = 5),
                    event_date Date,
                    event_timestamp DateTime,
                    
                    -- Customer Info
                    customer_id Nullable(String),
                    customer_match_method Nullable(String),
                    email Nullable(String),
                    phone Nullable(String),
                    
                    -- Payment Details
                    amount Decimal(18, 2) DEFAULT 0,
                    currency String DEFAULT 'INR',
                    
                    -- Payment Mode & UDFs (NEW)
                    payment_mode Nullable(String),
                    udf1 Nullable(String),
                    udf2 Nullable(String),
                    udf3 Nullable(String),
                    udf4 Nullable(String),
                    udf5 Nullable(String),
                    
                    -- Status Fields
                    intent_status Nullable(String),
                    frontend_status Nullable(String),
                    backend_status Nullable(String),
                    error_message Nullable(String),
                    
                    -- Source
                    source_collection String,
                    
                    -- Metadata
                    inserted_at DateTime DEFAULT now()
                )
                ENGINE = MergeTree()
                PARTITION BY toYYYYMM(event_date)
                PRIMARY KEY (transaction_id, event_type, event_timestamp)
                ORDER BY (transaction_id, event_type, event_timestamp)
            """,
            
            # ===== FACT TABLE: Payment Mismatches =====
            'payment_mismatches_fact': """
                CREATE TABLE IF NOT EXISTS payment_mismatches_fact
                (
                    -- Keys
                    transaction_id String,
                    mismatch_date Date DEFAULT toDate(now()),
                    
                    -- Customer Info
                    customer_id Nullable(String),
                    customer_name Nullable(String),
                    email Nullable(String),
                    phone Nullable(String),
                    
                    -- Mismatch Details
                    mismatch_type String,
                    mismatch_severity Enum8('LOW' = 1, 'MEDIUM' = 2, 'HIGH' = 3),
                    action_required String,
                    
                    -- Payment Details
                    amount Decimal(18, 2),
                    currency String DEFAULT 'INR',
                    payment_mode Nullable(String),
                    
                    -- Status Comparison
                    intent_status Nullable(String),
                    intent_date Nullable(DateTime),
                    frontend_status Nullable(String),
                    frontend_date Nullable(DateTime),
                    backend_status Nullable(String),
                    backend_date Nullable(DateTime),
                    
                    -- Source Information
                    source_collections Array(String),
                    
                    -- Metadata
                    reconciled_at DateTime,
                    inserted_at DateTime DEFAULT now()
                )
                ENGINE = ReplacingMergeTree(inserted_at)
                PARTITION BY toYYYYMM(mismatch_date)
                PRIMARY KEY (transaction_id, mismatch_date)
                ORDER BY (transaction_id, mismatch_severity, mismatch_date)
            """,
            
            # ===== FACT TABLE: Unidentified Payments =====
            'unidentified_payments_fact': """
                CREATE TABLE IF NOT EXISTS unidentified_payments_fact
                (
                    -- Keys
                    transaction_id String,
                    identified_date Date DEFAULT toDate(now()),
                    
                    -- Status
                    status String DEFAULT 'UNIDENTIFIED',
                    priority Enum8('LOW' = 1, 'MEDIUM' = 2, 'HIGH' = 3),
                    reason String,
                    
                    -- Available Identifiers
                    available_email Nullable(String),
                    available_phone Nullable(String),
                    available_crn Nullable(String),
                    available_auth_id Nullable(String),
                    
                    -- Payment Details
                    amount Decimal(18, 2),
                    currency String DEFAULT 'INR',
                    frontend_status Nullable(String),
                    backend_status Nullable(String),
                    payment_date Nullable(DateTime),
                    
                    -- Source Information
                    source_collections Array(String),
                    
                    -- Mismatch Info
                    has_mismatch UInt8 DEFAULT 0,
                    mismatch_severity Nullable(String),
                    
                    -- Action
                    action_required String,
                    
                    -- Metadata
                    identified_at DateTime,
                    inserted_at DateTime DEFAULT now()
                )
                ENGINE = ReplacingMergeTree(inserted_at)
                PARTITION BY toYYYYMM(identified_date)
                PRIMARY KEY (transaction_id, identified_date)
                ORDER BY (transaction_id, priority, identified_date)
            """
        }
    
    def get_indexes(self):
        """Returns index definitions"""
        return {
            'idx_customer_payments_status': 
                "CREATE INDEX IF NOT EXISTS idx_customer_payments_status ON customer_payments_fact (subscription_status) TYPE minmax GRANULARITY 4",
            
            'idx_customer_payments_has_mismatches':
                "CREATE INDEX IF NOT EXISTS idx_customer_payments_has_mismatches ON customer_payments_fact (has_mismatches) TYPE set(2) GRANULARITY 4",
            
            'idx_payment_events_customer':
                "CREATE INDEX IF NOT EXISTS idx_payment_events_customer ON payment_events (customer_id) TYPE bloom_filter GRANULARITY 4",
            
            'idx_payment_events_amount':
                "CREATE INDEX IF NOT EXISTS idx_payment_events_amount ON payment_events (amount) TYPE minmax GRANULARITY 4",
            
            'idx_mismatches_severity':
                "CREATE INDEX IF NOT EXISTS idx_mismatches_severity ON payment_mismatches_fact (mismatch_severity) TYPE set(4) GRANULARITY 4"
        }
    
    def drop_materialized_views(self):
        """Drop materialized views that are no longer needed"""
        print(f"\n[3] Checking for old materialized views...")
        
        views_to_drop = [
            'mv_daily_payment_summary',
            'mv_customer_payment_summary'
        ]
        
        for view_name in views_to_drop:
            try:
                # Check if view exists
                result = self.client.query(f"SHOW TABLES LIKE '{view_name}'")
                if result.result_rows:
                    self.client.command(f"DROP TABLE IF EXISTS {view_name}")
                    print(f"    ✓ Dropped: {view_name}")
                else:
                    print(f"    ℹ Not found: {view_name}")
            except Exception as e:
                print(f"    ⚠ Could not drop {view_name}: {e}")
    
    def create_tables(self):
        """Create all tables"""
        print(f"\n[4] Creating tables...")
        
        schema = self.get_complete_schema()
        success_count = 0
        
        for table_name, create_sql in schema.items():
            try:
                self.client.command(create_sql.strip())
                print(f"    ✓ Created/verified: {table_name}")
                success_count += 1
            except Exception as e:
                print(f"    ✗ Failed {table_name}: {e}")
        
        print(f"    Summary: {success_count}/{len(schema)} tables created")
        return success_count == len(schema)
    
    def create_indexes(self):
        """Create all indexes"""
        print(f"\n[5] Creating indexes...")
        
        indexes = self.get_indexes()
        success_count = 0
        
        for idx_name, idx_sql in indexes.items():
            try:
                self.client.command(idx_sql.strip())
                print(f"    ✓ Created: {idx_name}")
                success_count += 1
            except Exception as e:
                # Indexes might already exist, that's okay
                if "already exists" in str(e).lower():
                    print(f"    ℹ Already exists: {idx_name}")
                    success_count += 1
                else:
                    print(f"    ✗ Failed {idx_name}: {e}")
        
        return success_count == len(indexes)
    
    def verify_schema(self):
        """Verify the schema is correct"""
        print(f"\n[6] Verifying schema...")
        
        # Check all tables exist
        result = self.client.query(f"SHOW TABLES FROM {self.database}")
        tables = [row[0] for row in result.result_rows]
        
        expected_tables = list(self.get_complete_schema().keys())
        
        print(f"    Tables found: {len(tables)}")
        for table in sorted(tables):
            status = "✓" if table in expected_tables else "?"
            print(f"      {status} {table}")
        
        # Verify critical columns exist in customers_dim
        print(f"\n    Verifying customers_dim columns...")
        result = self.client.query("DESCRIBE customers_dim")
        columns = {row[0]: row[1] for row in result.result_rows}
        
        critical_columns = {
            'customer_id': 'String',
            'source': 'Nullable(String)',
            'email': 'Nullable(String)',
            'phone': 'Nullable(String)'
        }
        
        all_good = True
        for col_name, expected_type in critical_columns.items():
            if col_name in columns:
                print(f"      ✓ {col_name}: {columns[col_name]}")
            else:
                print(f"      ✗ MISSING: {col_name}")
                all_good = False
        
        # Verify payment_events has new columns
        print(f"\n    Verifying payment_events columns...")
        result = self.client.query("DESCRIBE payment_events")
        columns = {row[0]: row[1] for row in result.result_rows}
        
        new_columns = ['payment_mode', 'udf1', 'udf2', 'udf3', 'udf4', 'udf5']
        for col_name in new_columns:
            if col_name in columns:
                print(f"      ✓ {col_name}: {columns[col_name]}")
            else:
                print(f"      ✗ MISSING: {col_name}")
                all_good = False
        
        return all_good
    
    def migrate_existing_data(self):
        """
        Safe migration for existing deployments
        Adds missing columns without data loss
        """
        print(f"\n[7] Checking for schema migrations...")
        
        migrations = []
        
        # Check if source column exists in customers_dim
        try:
            result = self.client.query("DESCRIBE customers_dim")
            columns = [row[0] for row in result.result_rows]
            
            if 'source' not in columns:
                migrations.append({
                    'table': 'customers_dim',
                    'sql': 'ALTER TABLE customers_dim ADD COLUMN IF NOT EXISTS source Nullable(String)',
                    'description': 'Add source column to customers_dim'
                })
        except:
            pass  # Table doesn't exist yet
        
        # Execute migrations
        if migrations:
            print(f"    Found {len(migrations)} migration(s) to apply:")
            for migration in migrations:
                print(f"      → {migration['description']}")
                try:
                    self.client.command(migration['sql'])
                    print(f"        ✓ Applied")
                except Exception as e:
                    print(f"        ✗ Failed: {e}")
        else:
            print(f"    ✓ Schema is up to date, no migrations needed")
        
        return True
    
    def deploy(self):
        """Complete deployment process"""
        print("="*80)
        print(f"UNIFIED SCHEMA DEPLOYMENT v{self.SCHEMA_VERSION}")
        print(f"Date: {self.SCHEMA_DATE}")
        print("="*80)
        
        if not self.connect():
            return False
        
        if not self.create_database():
            return False
        
        # Drop old materialized views first
        self.drop_materialized_views()
        
        # Apply migrations first (for existing deployments)
        self.migrate_existing_data()
        
        if not self.create_tables():
            return False
        
        if not self.create_indexes():
            return False
        
        if not self.verify_schema():
            return False
        
        print("\n" + "="*80)
        print("✓ SCHEMA DEPLOYMENT COMPLETE")
        print("="*80)
        print(f"\nDatabase: {self.database}")
        print(f"Schema Version: {self.SCHEMA_VERSION}")
        print(f"\nNext steps:")
        print("  1. Run: python mongodb_to_clickhouse_sync.py")
        print("  2. Verify data in Metabase/ClickHouse")
        
        return True
    
    def close(self):
        """Close connection"""
        if self.client:
            self.client.close()


def main():
    """Main execution"""
    
    # Show configuration
    print("\nConfiguration:")
    print(f"  CLICKHOUSE_HOST: {CLICKHOUSE_HOST}")
    print(f"  CLICKHOUSE_PORT: {CLICKHOUSE_PORT}")
    print(f"  CLICKHOUSE_DATABASE: {CLICKHOUSE_DATABASE}")
    print(f"  CLICKHOUSE_SECURE: {CLICKHOUSE_SECURE}")
    
    # Confirm for cloud deployments
    if CLICKHOUSE_SECURE or CLICKHOUSE_PORT == 443:
        response = input(f"\n⚠️  This looks like a CLOUD deployment. Continue? (yes/no): ")
        if response.lower() != 'yes':
            print("Aborted.")
            return
    
    manager = ClickHouseSchemaManager()
    
    try:
        success = manager.deploy()
        sys.exit(0 if success else 1)
    except KeyboardInterrupt:
        print("\n\nAborted by user")
        sys.exit(1)
    except Exception as e:
        print(f"\n✗ Deployment failed: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    finally:
        manager.close()


if __name__ == "__main__":
    main()