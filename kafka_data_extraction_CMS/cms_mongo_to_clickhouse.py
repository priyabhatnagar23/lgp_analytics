"""
MongoDB to ClickHouse Sync Script - ULTRA ROBUST VERSION
Safely handles None/missing nested fields with proper null checking
"""

import os
import sys
from datetime import datetime
from pymongo import MongoClient
import clickhouse_connect
from dotenv import load_dotenv
import json

load_dotenv()

# MongoDB
MONGO_URI = os.getenv('MONGO_URI')
MONGO_DB_NAME = os.getenv('MONGO_DB_NAME', 'updated_cms_analytics')

# ClickHouse
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 443))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD')
CLICKHOUSE_DATABASE = os.getenv('CLICKHOUSE_DATABASE', 'cms_analytics')
CLICKHOUSE_SECURE = os.getenv('CLICKHOUSE_SECURE', 'true').lower() == 'true'

BATCH_SIZE = 1000

print("=" * 80)
print("MONGODB -> CLICKHOUSE SYNC (ULTRA ROBUST - NULL-SAFE)")
print("=" * 80)
print(f"Source: MongoDB - {MONGO_DB_NAME}")
print(f"Destination: ClickHouse - {CLICKHOUSE_DATABASE}")
print("=" * 80)

def safe_get(obj, *keys, default=None):
    """Safely get nested dictionary values, returning default if any key is missing or None"""
    try:
        result = obj
        for key in keys:
            if result is None:
                return default
            result = result.get(key)
        return result if result is not None else default
    except (AttributeError, TypeError):
        return default

def connect_mongodb():
    """Connect to MongoDB"""
    try:
        client = MongoClient(MONGO_URI)
        db = client[MONGO_DB_NAME]
        print(f"[OK] Connected to MongoDB: {MONGO_DB_NAME}")
        return db
    except Exception as e:
        print(f"[X] MongoDB connection failed: {e}")
        sys.exit(1)

def connect_clickhouse():
    """Connect to ClickHouse"""
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
            database=CLICKHOUSE_DATABASE,
            secure=CLICKHOUSE_SECURE
        )
        print(f"[OK] Connected to ClickHouse: {CLICKHOUSE_DATABASE}")
        return client
    except Exception as e:
        print(f"[X] ClickHouse connection failed: {e}")
        sys.exit(1)

def get_last_sync_timestamp(clickhouse_client, table_name):
    """Get the last updated_at timestamp from ClickHouse"""
    try:
        result = clickhouse_client.query(
            f"SELECT max(updated_at) as last_sync FROM {table_name} FINAL"
        )
        if result.result_rows and result.result_rows[0][0]:
            last_sync = result.result_rows[0][0]
            print(f"  Last sync for {table_name}: {last_sync}")
            return last_sync
        return None
    except:
        print(f"  No previous sync found for {table_name}")
        return None

def parse_date_string(date_str):
    """Parse date string from CMS to datetime"""
    if not date_str:
        return None
    try:
        return datetime.fromisoformat(date_str.replace('Z', '+00:00'))
    except:
        try:
            return datetime.strptime(date_str[:10], '%Y-%m-%d')
        except:
            return None

def extract_genre(genres_list):
    """Extract primary genre from genres array"""
    if not genres_list or not isinstance(genres_list, list) or len(genres_list) == 0:
        return None
    return safe_get(genres_list[0], 'Genre')

def extract_vod_type(distribution_data):
    """Extract VOD type from distribution data"""
    if not distribution_data:
        return None
    
    dist_partner_lang = safe_get(distribution_data, 'Distribution_Partner_Language', default=[])
    if dist_partner_lang and len(dist_partner_lang) > 0:
        vod_type = safe_get(dist_partner_lang[0], 'VOD_Type', 'VOD_Type')
        return vod_type
    return None

def extract_language(distribution_data):
    """Extract primary language from distribution data"""
    if not distribution_data:
        return None
    
    dist_partner_lang = safe_get(distribution_data, 'Distribution_Partner_Language', default=[])
    if dist_partner_lang and len(dist_partner_lang) > 0:
        language = safe_get(dist_partner_lang[0], 'Language', 'Name')
        return language
    return None

def sync_video_events(mongo_db, clickhouse_client):
    """Sync video events from MongoDB to ClickHouse"""
    print("\n[VIDEO] Syncing Video Events...")
    
    collection = mongo_db['video_events_raw']
    
    # Get last sync time
    last_sync = get_last_sync_timestamp(clickhouse_client, 'video_events_raw')
    
    if last_sync:
        query = {'updated_at': {'$gt': last_sync}}
        print(f"  Syncing events updated after: {last_sync}")
    else:
        query = {}
        print(f"  Full sync (first time)")
    
    total_count = collection.count_documents(query)
    print(f"  Total events to sync: {total_count}")
    
    if total_count == 0:
        print("  [OK] No new events to sync")
        return 0
    
    cursor = collection.find(query)
    
    batch = []
    synced_count = 0
    error_count = 0
    
    for doc in cursor:
        try:
            # Extract timestamp
            raw_data = doc.get('raw_data', {})
            timestamp_value = safe_get(raw_data, 'timestamp')
            
            if isinstance(timestamp_value, dict) and '$numberLong' in timestamp_value:
                timestamp = int(timestamp_value['$numberLong'])
            elif isinstance(timestamp_value, int):
                timestamp = timestamp_value
            else:
                timestamp_value = doc.get('timestamp', 0)
                if isinstance(timestamp_value, dict) and '$numberLong' in timestamp_value:
                    timestamp = int(timestamp_value['$numberLong'])
                else:
                    timestamp = int(timestamp_value) if timestamp_value else 0
            
            # Convert to datetime
            if timestamp:
                event_datetime = datetime.fromtimestamp(timestamp / 1000)
                event_date = event_datetime.date()
            else:
                event_datetime = datetime.now()
                event_date = event_datetime.date()
            
            # Handle received_at
            received_at_value = doc.get('received_at')
            if isinstance(received_at_value, dict) and '$numberLong' in received_at_value:
                received_at = int(received_at_value['$numberLong'])
            elif isinstance(received_at_value, int):
                received_at = received_at_value
            else:
                received_at = None
            
            # Build row as LIST for ClickHouse (not dict!)
            row = [
                str(doc.get('event_id', '')),
                str(doc.get('user_id', 'unknown')),
                str(doc.get('content_id', 'unknown')),
                str(doc.get('video_id', 'unknown')),
                str(doc.get('session_id', 'unknown')),
                str(doc.get('event_type', 'unknown')),
                str(doc.get('event_name', 'unknown')),
                timestamp,
                received_at,
                event_date,
                event_datetime,
                str(doc.get('platform', 'unknown')),
                doc.get('device_model'),
                doc.get('app_version'),
                doc.get('os_version'),
                doc.get('network_type'),
                doc.get('player'),
                json.dumps(doc.get('payload', {})),
                json.dumps(doc.get('details', {})),
                int(doc.get('kafka_partition', 0)),
                int(doc.get('kafka_offset', 0)),
                doc.get('extracted_at', datetime.now()),
                doc.get('updated_at', datetime.now())
            ]
            
            batch.append(row)
            
            if len(batch) >= BATCH_SIZE:
                try:
                    columns = ['event_id', 'user_id', 'content_id', 'video_id', 'session_id',
                               'event_type', 'event_name', 'timestamp', 'received_at', 'event_date',
                               'event_datetime', 'platform', 'device_model', 'app_version', 'os_version',
                               'network_type', 'player', 'payload', 'details', 'kafka_partition',
                               'kafka_offset', 'extracted_at', 'updated_at']
                    clickhouse_client.insert(
                        'video_events_raw',
                        batch,
                        column_names=columns
                    )
                    synced_count += len(batch)
                    print(f"\r  Synced: {synced_count}/{total_count} events", end='')
                    batch = []
                except Exception as e:
                    print(f"\n  [X] Error inserting batch: {e}")
                    batch = []  # Clear failed batch
                
        except Exception as e:
            error_count += 1
            if error_count <= 5:
                print(f"\n  [X] Error processing event {doc.get('event_id')}: {e}")
    
    # Insert remaining batch
    if batch:
        try:
            columns = ['event_id', 'user_id', 'content_id', 'video_id', 'session_id',
                       'event_type', 'event_name', 'timestamp', 'received_at', 'event_date',
                       'event_datetime', 'platform', 'device_model', 'app_version', 'os_version',
                       'network_type', 'player', 'payload', 'details', 'kafka_partition',
                       'kafka_offset', 'extracted_at', 'updated_at']
            clickhouse_client.insert(
                'video_events_raw',
                batch,
                column_names=columns
            )
            synced_count += len(batch)
        except Exception as e:
            print(f"\n  [X] Error inserting final batch: {e}")
    
    print(f"\n  [OK] Video Events synced: {synced_count}")
    if error_count > 0:
        print(f"  [WARNING] Errors: {error_count}")
    
    return synced_count

def sync_content_metadata(mongo_db, clickhouse_client):
    """Sync content metadata - NULL-SAFE EXTRACTION"""
    print("\n[METADATA] Syncing Content Metadata (Assets Only)...")
    print("  [STAR] NULL-SAFE nested data extraction")
    
    collection = mongo_db['content_metadata_raw']
    
    # Get last sync time
    last_sync = get_last_sync_timestamp(clickhouse_client, 'content_metadata')
    
    # Build query
    base_query = {'model': 'asset'}
    if last_sync:
        base_query['updated_at'] = {'$gt': last_sync}
        print(f"  Syncing assets updated after: {last_sync}")
    else:
        print(f"  Full sync (first time)")
    
    total_count = collection.count_documents(base_query)
    print(f"  Total assets to sync: {total_count}")
    
    if total_count == 0:
        print("  [OK] No new assets to sync")
        return 0
    
    cursor = collection.find(base_query)
    
    batch = []
    synced_count = 0
    error_count = 0
    skipped_count = 0
    
    for doc in cursor:
        try:
            # ========== SAFE NESTED EXTRACTION ==========
            raw_data = doc.get('raw_data', {})
            cms_data = safe_get(raw_data, 'data', default={})
            
            if not cms_data:
                # Skip if no CMS data
                skipped_count += 1
                continue
            
            # Extract Asset Details - ALL WITH SAFE_GET
            asset_detail = safe_get(cms_data, 'Asset_Detail', default={})
            asset_fields = safe_get(asset_detail, 'Asset_Fields', default={})
            metadata = safe_get(asset_detail, 'MetaData', default={})
            
            # Extract Studio
            studio_name = safe_get(cms_data, 'Studio', 'Studio_Name')
            
            # Extract Genres
            genres = safe_get(metadata, 'Genres', default=[])
            primary_genre = extract_genre(genres)
            
            # Extract Distribution data
            distribution = safe_get(cms_data, 'Distribution', default={})
            vod_type = extract_vod_type(distribution)
            primary_language = extract_language(distribution)
            
            # Extract Dates
            start_date_str = safe_get(asset_fields, 'Start_Date')
            end_date_str = safe_get(asset_fields, 'End_Date')
            start_date = parse_date_string(start_date_str)
            end_date = parse_date_string(end_date_str)
            
            # Extract Release Year
            release_year_str = safe_get(metadata, 'Release_Year', 'Year')
            try:
                release_year = int(release_year_str) if release_year_str else None
            except:
                release_year = None
            
            # Extract Rating
            rating = safe_get(metadata, 'Rating')
            
            # Duration
            duration_minutes = None
            
            # Classification flags
            is_premiere = 0
            is_library = 0  
            is_subscription_driver = 0
            
            if vod_type == 'SVOD':
                is_subscription_driver = 1
            
            # Extract asset identifiers
            asset_id = safe_get(cms_data, 'Asset_ID')
            asset_name = safe_get(cms_data, 'Asset_Name')
            asset_type = safe_get(cms_data, 'Asset_Type')
            
            # Build row as LIST for ClickHouse (not dict!)
            row = [
                str(doc.get('document_id', '')),
                asset_id,
                asset_name,
                asset_type,
                vod_type,
                studio_name,
                primary_language,
                primary_genre,
                start_date,
                end_date,
                release_year,
                is_premiere,
                is_library,
                is_subscription_driver,
                rating,
                duration_minutes,
                doc.get('extracted_at', datetime.now()),
                doc.get('updated_at', datetime.now())
            ]
            
            batch.append(row)
            
            if len(batch) >= BATCH_SIZE:
                try:
                    columns = ['document_id', 'asset_id', 'asset_name', 'asset_type', 'vod_type',
                               'studio_name', 'primary_language', 'primary_genre', 'start_date', 'end_date',
                               'release_year', 'is_premiere', 'is_library', 'is_subscription_driver',
                               'rating', 'duration_minutes', 'extracted_at', 'updated_at']
                    clickhouse_client.insert(
                        'content_metadata',
                        batch,
                        column_names=columns
                    )
                    synced_count += len(batch)
                    print(f"\r  Synced: {synced_count}/{total_count} assets", end='')
                    batch = []
                except Exception as e:
                    print(f"\n  [X] Error inserting batch: {e}")
                    error_count += len(batch)
                    batch = []
                
        except Exception as e:
            error_count += 1
            if error_count <= 5:
                print(f"\n  [X] Error processing asset {doc.get('document_id')}: {e}")
    
    # Insert remaining batch
    if batch:
        try:
            columns = ['document_id', 'asset_id', 'asset_name', 'asset_type', 'vod_type',
                       'studio_name', 'primary_language', 'primary_genre', 'start_date', 'end_date',
                       'release_year', 'is_premiere', 'is_library', 'is_subscription_driver',
                       'rating', 'duration_minutes', 'extracted_at', 'updated_at']
            clickhouse_client.insert(
                'content_metadata',
                batch,
                column_names=columns
            )
            synced_count += len(batch)
        except Exception as e:
            print(f"\n  [X] Error inserting final batch: {e}")
            error_count += len(batch)
    
    print(f"\n  [OK] Content Metadata synced: {synced_count}")
    if skipped_count > 0:
        print(f"  [i] Skipped (no CMS data): {skipped_count}")
    if error_count > 0:
        print(f"  [WARNING] Errors: {error_count}")
    
    return synced_count

def aggregate_session_summary(clickhouse_client):
    """Aggregate video events into session summaries"""
    print("\n[REFRESH] Aggregating Session Summaries...")
    
    try:
        query = """
        INSERT INTO session_summary
        SELECT
            session_id,
            any(user_id) as user_id,
            any(content_id) as content_id,
            
            toDate(min(event_datetime)) as session_date,
            min(event_datetime) as session_start_time,
            max(event_datetime) as session_end_time,
            
            any(platform) as platform,
            any(device_model) as device_model,
            
            count() as total_events,
            countIf(event_type = 'play') as play_events,
            countIf(event_type = 'pause') as pause_events,
            
            0 as total_minutes_watched,
            
            min(timestamp) as first_event_timestamp,
            max(timestamp) as last_event_timestamp,
            
            now() as created_at,
            now() as updated_at
        FROM video_events_raw FINAL
        WHERE session_id != 'unknown'
        GROUP BY session_id
        """
        
        clickhouse_client.command(query)
        print("  [OK] Session summaries aggregated")
        
    except Exception as e:
        print(f"  [WARNING] Error aggregating sessions: {e}")

def aggregate_daily_content_metrics(clickhouse_client):
    """Aggregate daily content consumption metrics"""
    print("\n[CHART] Aggregating Daily Content Metrics...")
    
    try:
        query = """
        INSERT INTO daily_content_metrics
        SELECT
            event_date as metric_date,
            content_id,
            
            uniqExact(user_id) as unique_viewers,
            countIf(event_type = 'play') as total_views,
            uniqExact(session_id) as total_sessions,
            0 as total_minutes_consumed,
            
            countIf(platform = 'android') as platform_android,
            countIf(platform = 'iOS' OR platform = 'ios') as platform_ios,
            countIf(platform = 'web') as platform_web,
            countIf(platform = 'androidTv' OR platform = 'androidtv') as platform_androidtv,
            countIf(platform NOT IN ('android', 'iOS', 'ios', 'web', 'androidTv', 'androidtv')) as platform_other,
            
            now() as created_at,
            now() as updated_at
        FROM video_events_raw FINAL
        WHERE content_id != 'unknown'
        GROUP BY metric_date, content_id
        """
        
        clickhouse_client.command(query)
        print("  [OK] Daily content metrics aggregated")
        
    except Exception as e:
        print(f"  [WARNING] Error aggregating daily content metrics: {e}")

def aggregate_daily_platform_metrics(clickhouse_client):
    """Aggregate daily platform engagement metrics"""
    print("\n[MOBILE] Aggregating Daily Platform Metrics...")
    
    try:
        query = """
        INSERT INTO daily_platform_metrics
        SELECT
            event_date as metric_date,
            platform,
            
            0 as total_platform_minutes,
            uniqExact(user_id) as unique_users,
            countIf(event_type = 'play') as total_views,
            uniqExact(session_id) as total_sessions,
            
            now() as created_at,
            now() as updated_at
        FROM video_events_raw FINAL
        WHERE platform != ''
        GROUP BY metric_date, platform
        """
        
        clickhouse_client.command(query)
        print("  [OK] Daily platform metrics aggregated")
        
    except Exception as e:
        print(f"  [WARNING] Error aggregating daily platform metrics: {e}")

def aggregate_daily_user_activity(clickhouse_client):
    """Aggregate daily user activity"""
    print("\n[USER] Aggregating Daily User Activity...")
    
    try:
        query = """
        INSERT INTO daily_user_activity
        SELECT
            event_date as activity_date,
            user_id,
            
            uniqExact(session_id) as total_sessions,
            0 as total_minutes,
            countIf(event_type = 'play') as total_views,
            
            groupUniqArray(platform) as platforms_used,
            groupUniqArray(content_id) as content_watched,
            
            now() as created_at,
            now() as updated_at
        FROM video_events_raw FINAL
        WHERE user_id != 'unknown'
        GROUP BY activity_date, user_id
        """
        
        clickhouse_client.command(query)
        print("  [OK] Daily user activity aggregated")
        
    except Exception as e:
        print(f"  [WARNING] Error aggregating daily user activity: {e}")

def aggregate_content_performance_summary(clickhouse_client):
    """Aggregate content lifetime performance with metadata"""
    print("\n[AGGREGATE] Aggregating Content Performance Summary...")
    
    try:
        clickhouse_client.command("TRUNCATE TABLE content_performance_summary")

        query = """
        INSERT INTO content_performance_summary
        SELECT
            v.content_id,
            any(c.asset_name) as asset_name,
            any(c.asset_type) as asset_type,
            any(c.vod_type) as vod_type,
            any(c.studio_name) as studio_name,
            any(c.primary_language) as primary_language,
            any(c.primary_genre) as primary_genre,
            any(c.is_premiere) as is_premiere,
            any(c.is_library) as is_library,
            any(c.is_subscription_driver) as is_subscription_driver,
            
            uniqExact(v.user_id) as total_unique_viewers,
            countIf(v.event_type = 'play') as total_views,
            0 as total_minutes_consumed,
            min(v.event_date) as first_view_date,
            max(v.event_date) as last_view_date,
            now() as created_at,
            now() as updated_at
        FROM (SELECT * FROM video_events_raw FINAL) v
        LEFT JOIN (SELECT * FROM content_metadata FINAL) c 
            ON v.content_id = c.asset_id 
            OR concat('M_', v.content_id) = c.asset_id
        WHERE v.content_id != 'unknown'
        GROUP BY v.content_id
        """
        
        clickhouse_client.command(query)
        print("  [OK] Content performance summary aggregated")
        
    except Exception as e:
        print(f"  [WARNING] Error aggregating content performance: {e}")

def verify_sync(mongo_db, clickhouse_client):
    """Verify data in ClickHouse"""
    print("\n[VERIFY] Verifying Sync...")
    
    try:
        # Video events
        mongo_count = mongo_db['video_events_raw'].count_documents({})
        result = clickhouse_client.query("SELECT count() FROM video_events_raw FINAL")
        ch_count = result.first_row[0]
        print(f"\n  Video Events:")
        print(f"    MongoDB: {mongo_count}")
        print(f"    ClickHouse: {ch_count}")
        if mongo_count == ch_count:
            print(f"    [OK] Counts match!")
        else:
            print(f"    [WARNING] Difference: {abs(mongo_count - ch_count)}")
        
        # Content metadata (assets only)
        mongo_asset_count = mongo_db['content_metadata_raw'].count_documents({'model': 'asset'})
        result = clickhouse_client.query("SELECT count() FROM content_metadata FINAL")
        ch_asset_count = result.first_row[0]
        print(f"\n  Content Metadata (Assets):") 
        print(f"    MongoDB: {mongo_asset_count}")
        print(f"    ClickHouse: {ch_asset_count}")
        if mongo_asset_count == ch_asset_count:
            print(f"    [OK] Counts match!")
        else:
            print(f"    [WARNING] Difference: {abs(mongo_asset_count - ch_asset_count)}")
        
        # Show sample with data
        print(f"\n  Sample ClickHouse Content Records:")
        result = clickhouse_client.query("""
            SELECT asset_id, asset_name, asset_type, vod_type, studio_name, primary_language, primary_genre 
            FROM content_metadata FINAL 
            WHERE asset_id IS NOT NULL
            LIMIT 3
        """)
        if result.row_count > 0:
            for row in result.result_rows:
                print(f"    • {row[1]} ({row[2]}) - VOD: {row[3]}, Studio: {row[4]}, Lang: {row[5]}, Genre: {row[6]}")
        
        # Count records with actual data
        result = clickhouse_client.query("""
            SELECT 
                countIf(vod_type IS NOT NULL) as has_vod,
                countIf(primary_language IS NOT NULL) as has_lang,
                countIf(primary_genre IS NOT NULL) as has_genre
            FROM content_metadata FINAL
        """)
        if result.row_count > 0:
            row = result.first_row
            print(f"\n  Data Quality:")
            print(f"    Records with VOD Type: {row[0]}")
            print(f"    Records with Language: {row[1]}")
            print(f"    Records with Genre: {row[2]}")
    
    except Exception as e:
        print(f"  [X] Verification failed: {e}")

def main():
    """Main sync process"""
    
    # Connect
    mongo_db = connect_mongodb()
    clickhouse_client = connect_clickhouse()
    
    print("\n" + "="*80)
    print("STARTING SYNC PROCESS")
    print("="*80)
    
    # Sync raw data
    video_synced = sync_video_events(mongo_db, clickhouse_client)
    content_synced = sync_content_metadata(mongo_db, clickhouse_client)
    
    # Run aggregations (only if new data was synced)
    if video_synced > 0 or content_synced > 0:
        print("\n" + "="*80)
        print("RUNNING AGGREGATIONS")
        print("="*80)
        
        aggregate_session_summary(clickhouse_client)
        aggregate_daily_content_metrics(clickhouse_client)
        aggregate_daily_platform_metrics(clickhouse_client)
        aggregate_daily_user_activity(clickhouse_client)
        aggregate_content_performance_summary(clickhouse_client)
    else:
        print("\n[OK] No new data to aggregate")
    
    # Verify
    verify_sync(mongo_db, clickhouse_client)
    
    print("\n" + "=" * 80)
    print(" SYNC COMPLETE")
    print("=" * 80)
    print(f"  Video Events synced: {video_synced}")
    print(f"  Content Metadata synced: {content_synced}")
    print("\nNext step: Query ClickHouse for dashboard metrics")
    print("=" * 80)

if __name__ == "__main__":
    main()