"""
ClickHouse Schema for CMS Analytics - UPDATED VERSION
Creates tables for video events, content metadata, and pre-aggregated metrics
Added: vod_type field
Fixed: Better handling of nullable fields
"""
import os
import sys
import clickhouse_connect
from dotenv import load_dotenv

load_dotenv()

# ClickHouse connection
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 443))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD')
CLICKHOUSE_DATABASE = os.getenv('CLICKHOUSE_DATABASE', 'cms_analytics')
CLICKHOUSE_SECURE = os.getenv('CLICKHOUSE_SECURE', 'true').lower() == 'true'

print("="*80)
print("CMS ANALYTICS - CLICKHOUSE SCHEMA SETUP (UPDATED)")
print("="*80)
print(f"Host: {CLICKHOUSE_HOST}")
print(f"Database: {CLICKHOUSE_DATABASE}")
print("="*80)

def connect_clickhouse():
    """Connect to ClickHouse (without specifying database first)"""
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
            secure=CLICKHOUSE_SECURE
        )
        print(f"✓ Connected to ClickHouse")
        return client
    except Exception as e:
        print(f"✗ Connection failed: {e}")
        sys.exit(1)

def create_database(client):
    """Create database if not exists"""
    try:
        client.command(f"CREATE DATABASE IF NOT EXISTS {CLICKHOUSE_DATABASE}")
        client.command(f"USE {CLICKHOUSE_DATABASE}")
        print(f"✓ Database '{CLICKHOUSE_DATABASE}' ready")
    except Exception as e:
        print(f"✗ Database creation failed: {e}")
        sys.exit(1)

def drop_and_recreate_tables(client):
    """Drop existing tables and recreate with updated schema"""
    tables_to_drop = [
        'content_performance_summary',
        'daily_user_activity',
        'daily_platform_metrics',
        'daily_content_metrics',
        'session_summary',
        'content_metadata',
        'video_events_raw'
    ]
    
    print("\nDropping existing tables...")
    for table in tables_to_drop:
        try:
            client.command(f"DROP TABLE IF EXISTS {table}")
            print(f"  ✓ Dropped {table}")
        except Exception as e:
            print(f"  ⚠ Could not drop {table}: {e}")

def create_tables(client):
    """Create all CMS Analytics tables with updated schema"""
    
    tables = {
        # ===== RAW VIDEO EVENTS TABLE =====
        'video_events_raw': """
            CREATE TABLE IF NOT EXISTS video_events_raw
            (
                event_id String,
                user_id String,
                content_id String,
                video_id String,
                session_id String,
                event_type String,
                event_name String,
                
                timestamp Int64,
                received_at Nullable(Int64),
                event_date Date,
                event_datetime DateTime,
                
                platform String,
                device_model Nullable(String),
                app_version Nullable(String),
                os_version Nullable(String),
                network_type Nullable(String),
                player Nullable(String),
                
                payload String,
                details String,
                
                kafka_partition Int32,
                kafka_offset Int64,
                extracted_at DateTime,
                updated_at DateTime DEFAULT now(),
                
                INDEX idx_user user_id TYPE bloom_filter GRANULARITY 4,
                INDEX idx_content content_id TYPE bloom_filter GRANULARITY 4,
                INDEX idx_session session_id TYPE bloom_filter GRANULARITY 4,
                INDEX idx_event event_type TYPE set(20) GRANULARITY 4
            )
            ENGINE = ReplacingMergeTree(updated_at)
            PARTITION BY toYYYYMM(event_date)
            PRIMARY KEY (event_id)
            ORDER BY (event_id, event_datetime, user_id)
            SETTINGS index_granularity = 8192
        """,
        
        # ===== CONTENT METADATA TABLE (ASSETS ONLY) - UPDATED WITH VOD_TYPE =====
        'content_metadata': """
            CREATE TABLE IF NOT EXISTS content_metadata
            (
                document_id String,
                asset_id Nullable(String),
                asset_name Nullable(String),
                asset_type Nullable(String),
                vod_type Nullable(String),
                
                studio_name Nullable(String),
                primary_language Nullable(String),
                primary_genre Nullable(String),
                
                start_date Nullable(DateTime),
                end_date Nullable(DateTime),
                release_year Nullable(UInt16),
                
                is_premiere UInt8,
                is_library UInt8,
                is_subscription_driver UInt8,
                
                rating Nullable(String),
                duration_minutes Nullable(Float32),
                
                extracted_at DateTime,
                updated_at DateTime DEFAULT now(),
                
                INDEX idx_doc document_id TYPE bloom_filter GRANULARITY 4,
                INDEX idx_asset asset_id TYPE bloom_filter GRANULARITY 4,
                INDEX idx_name asset_name TYPE bloom_filter GRANULARITY 4,
                INDEX idx_type asset_type TYPE set(10) GRANULARITY 4,
                INDEX idx_vod vod_type TYPE set(10) GRANULARITY 4,
                INDEX idx_studio studio_name TYPE bloom_filter GRANULARITY 4,
                INDEX idx_language primary_language TYPE set(50) GRANULARITY 4,
                INDEX idx_genre primary_genre TYPE set(100) GRANULARITY 4
            )
            ENGINE = ReplacingMergeTree(updated_at)
            PRIMARY KEY (document_id)
            ORDER BY (document_id, ifNull(asset_id, ''))
        """,
        
        # ===== SESSION SUMMARY TABLE =====
        'session_summary': """
            CREATE TABLE IF NOT EXISTS session_summary
            (
                session_id String,
                user_id String,
                content_id String,
                
                session_date Date,
                session_start_time DateTime,
                session_end_time Nullable(DateTime),
                
                platform String,
                device_model Nullable(String),
                
                total_events UInt32,
                play_events UInt32,
                pause_events UInt32,
                
                total_minutes_watched Float64,
                
                first_event_timestamp Int64,
                last_event_timestamp Int64,
                
                created_at DateTime,
                updated_at DateTime DEFAULT now(),
                
                INDEX idx_user user_id TYPE bloom_filter GRANULARITY 4,
                INDEX idx_content content_id TYPE bloom_filter GRANULARITY 4,
                INDEX idx_date session_date TYPE minmax GRANULARITY 1
            )
            ENGINE = ReplacingMergeTree(updated_at)
            PARTITION BY toYYYYMM(session_date)
            PRIMARY KEY (session_id)
            ORDER BY (session_id, session_date, user_id)
        """,
        
        # ===== DAILY CONTENT METRICS TABLE =====
        'daily_content_metrics': """
            CREATE TABLE IF NOT EXISTS daily_content_metrics
            (
                metric_date Date,
                content_id String,
                
                unique_viewers UInt32,
                total_views UInt32,
                total_sessions UInt32,
                total_minutes_consumed Float64,
                
                platform_android UInt32,
                platform_ios UInt32,
                platform_web UInt32,
                platform_androidtv UInt32,
                platform_other UInt32,
                
                created_at DateTime,
                updated_at DateTime DEFAULT now(),
                
                INDEX idx_date metric_date TYPE minmax GRANULARITY 1,
                INDEX idx_content content_id TYPE bloom_filter GRANULARITY 4
            )
            ENGINE = ReplacingMergeTree(updated_at)
            PARTITION BY toYYYYMM(metric_date)
            PRIMARY KEY (metric_date, content_id)
            ORDER BY (metric_date, content_id)
        """,
        
        # ===== DAILY PLATFORM METRICS TABLE =====
        'daily_platform_metrics': """
            CREATE TABLE IF NOT EXISTS daily_platform_metrics
            (
                metric_date Date,
                platform String,
                
                total_platform_minutes Float64,
                unique_users UInt32,
                total_views UInt32,
                total_sessions UInt32,
                
                created_at DateTime,
                updated_at DateTime DEFAULT now(),
                
                INDEX idx_date metric_date TYPE minmax GRANULARITY 1,
                INDEX idx_platform platform TYPE set(20) GRANULARITY 4
            )
            ENGINE = ReplacingMergeTree(updated_at)
            PARTITION BY toYYYYMM(metric_date)
            PRIMARY KEY (metric_date, platform)
            ORDER BY (metric_date, platform)
        """,
        
        # ===== DAILY USER ACTIVITY TABLE =====
        'daily_user_activity': """
            CREATE TABLE IF NOT EXISTS daily_user_activity
            (
                activity_date Date,
                user_id String,
                
                total_sessions UInt32,
                total_minutes Float64,
                total_views UInt32,
                
                platforms_used Array(String),
                content_watched Array(String),
                
                created_at DateTime,
                updated_at DateTime DEFAULT now(),
                
                INDEX idx_date activity_date TYPE minmax GRANULARITY 1,
                INDEX idx_user user_id TYPE bloom_filter GRANULARITY 4
            )
            ENGINE = ReplacingMergeTree(updated_at)
            PARTITION BY toYYYYMM(activity_date)
            PRIMARY KEY (activity_date, user_id)
            ORDER BY (activity_date, user_id)
        """,
        
        # ===== CONTENT PERFORMANCE SUMMARY - UPDATED WITH VOD_TYPE =====
        'content_performance_summary': """
            CREATE TABLE IF NOT EXISTS content_performance_summary
            (
                content_id String,
                asset_name Nullable(String),
                asset_type Nullable(String),
                vod_type Nullable(String),
                
                studio_name Nullable(String),
                primary_language Nullable(String),
                primary_genre Nullable(String),
                is_premiere UInt8,
                is_library UInt8,
                is_subscription_driver UInt8,
                
                total_unique_viewers UInt32,
                total_views UInt32,
                total_minutes_consumed Float64,
                
                first_view_date Nullable(Date),
                last_view_date Nullable(Date),
                
                created_at DateTime,
                updated_at DateTime DEFAULT now(),
                
                INDEX idx_content content_id TYPE bloom_filter GRANULARITY 4,
                INDEX idx_type asset_type TYPE set(10) GRANULARITY 4,
                INDEX idx_vod vod_type TYPE set(10) GRANULARITY 4,
                INDEX idx_studio studio_name TYPE bloom_filter GRANULARITY 4,
                INDEX idx_language primary_language TYPE set(50) GRANULARITY 4
            )
            ENGINE = ReplacingMergeTree(updated_at)
            PRIMARY KEY (content_id)
            ORDER BY (content_id, ifNull(asset_type, ''))
        """
    }
    
    print("\nCreating tables...")
    for table_name, create_sql in tables.items():
        try:
            client.command(create_sql)
            print(f"  ✓ {table_name}")
        except Exception as e:
            print(f"  ✗ {table_name}: {e}")
    
    print("\n✓ All tables created successfully")

def verify_schema(client):
    """Verify tables exist and show schema"""
    print("\nVerifying schema...")
    result = client.query(f"SHOW TABLES FROM {CLICKHOUSE_DATABASE}")
    tables = [row[0] for row in result.result_rows]
    
    expected = [
        'video_events_raw',
        'content_metadata',
        'session_summary',
        'daily_content_metrics',
        'daily_platform_metrics',
        'daily_user_activity',
        'content_performance_summary'
    ]
    
    print(f"\nTables found: {len(tables)}")
    for table in sorted(tables):
        status = "✓" if table in expected else "?"
        print(f"  {status} {table}")
    
    # Show content_metadata schema
    print("\n content_metadata schema (showing key fields):")
    result = client.query("DESCRIBE TABLE content_metadata")
    for row in result.result_rows:
        if row[0] in ['document_id', 'asset_id', 'asset_name', 'asset_type', 'vod_type', 'studio_name', 'primary_language']:
            print(f"  {row[0]:<20} {row[1]:<30}")
    
    return all(t in tables for t in expected)

def main():
    import sys
    
    # Check if user wants to drop and recreate
    if '--drop' in sys.argv or '--recreate' in sys.argv:
        print("\n  WARNING: This will DROP all existing tables and data!")
        confirm = input("Are you sure? Type 'yes' to continue: ").strip().lower()
        if confirm != 'yes':
            print("Operation cancelled")
            return
        do_drop = True
    else:
        do_drop = False
    
    client = connect_clickhouse()
    create_database(client)
    
    if do_drop:
        drop_and_recreate_tables(client)
    
    create_tables(client)
    
    if verify_schema(client):
        print("\n" + "="*80)
        print(" SCHEMA SETUP COMPLETE")
        print("="*80)
        print(f"\nDatabase: {CLICKHOUSE_DATABASE}")
        print("\nKey Updates:")
        print("  ✓ Added vod_type field to content_metadata")
        print("  ✓ Changed asset_id, asset_name, asset_type to Nullable(String)")
        print("  ✓ Added vod_type to content_performance_summary")
        print("\nNext step: Run diagnostic_clickhouse.py to test insertion")
        print("Or run cms_mongo_to_clickhouse.py to sync data")
    else:
        print("\n Schema verification failed")
        sys.exit(1)
    
    client.close()

if __name__ == "__main__":
    main()