"""
MongoDB Database Cleanup
Drops old CMS_analytics database and creates new updated_cms_analytics database
"""
import os
import sys
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

MONGO_URI = os.getenv('MONGO_URI')
OLD_DB_NAME = 'CMS_analytics'
NEW_DB_NAME = os.getenv('MONGO_DB_NAME', 'updated_cms_analytics')

print("=" * 80)
print("MONGODB DATABASE CLEANUP & SETUP")
print("=" * 80)

def connect_mongodb():
    """Connect to MongoDB"""
    try:
        client = MongoClient(MONGO_URI)
        print(f" Connected to MongoDB")
        return client
    except Exception as e:
        print(f" MongoDB connection failed: {e}")
        sys.exit(1)

def list_databases(client):
    """List all databases"""
    databases = client.list_database_names()
    print(f"\nExisting databases:")
    for db in databases:
        print(f"  - {db}")
    return databases

def drop_old_database(client):
    """Drop old CMS_analytics database"""
    databases = client.list_database_names()
    
    if OLD_DB_NAME in databases:
        print(f"\n  Found '{OLD_DB_NAME}' database")
        confirm = input(f"Are you sure you want to DROP '{OLD_DB_NAME}'? (yes/no): ").strip().lower()
        
        if confirm == 'yes':
            client.drop_database(OLD_DB_NAME)
            print(f"✓ Dropped '{OLD_DB_NAME}' database")
        else:
            print(f"✗ Operation cancelled")
            return False
    else:
        print(f"\n✓ '{OLD_DB_NAME}' database not found (already dropped or doesn't exist)")
    
    return True

def create_new_database(client):
    """Create new database with collections"""
    print(f"\n Creating new database: {NEW_DB_NAME}")
    
    db = client[NEW_DB_NAME]
    
    # Create collections
    collections = ['video_events_raw', 'content_metadata_raw']
    
    for collection_name in collections:
        if collection_name not in db.list_collection_names():
            db.create_collection(collection_name)
            print(f"   Created collection: {collection_name}")
        else:
            print(f"   Collection already exists: {collection_name}")
    
    # Create indexes
    print(f"\n Creating indexes...")
    
    # Video events indexes
    video_events = db['video_events_raw']
    video_events.create_index('event_id', unique=True)
    video_events.create_index('user_id')
    video_events.create_index('content_id')
    video_events.create_index('session_id')
    video_events.create_index('timestamp')
    video_events.create_index([('event_type', 1), ('timestamp', -1)])
    print("  ✓ video_events_raw indexes created")
    
    # Content metadata raw indexes (stores both assets and rails)
    content_metadata_raw = db['content_metadata_raw']
    content_metadata_raw.create_index('document_id', unique=True)
    content_metadata_raw.create_index('model')  # Index on model field ("asset" or "rail-placement")
    content_metadata_raw.create_index('asset_id')
    content_metadata_raw.create_index('asset_name')
    content_metadata_raw.create_index('asset_type')
    content_metadata_raw.create_index('rail_id')
    content_metadata_raw.create_index('studio_name')
    content_metadata_raw.create_index('primary_language')
    print("  ✓ content_metadata_raw indexes created")
    
    print(f"\n✓ Database '{NEW_DB_NAME}' setup complete")

def verify_setup(client):
    """Verify the setup"""
    print("\n" + "=" * 80)
    print("VERIFICATION")
    print("=" * 80)
    
    databases = client.list_database_names()
    
    print(f"\nAll databases:")
    for db in databases:
        if db not in ['admin', 'config', 'local']:
            collections = client[db].list_collection_names()
            print(f"  📁 {db}")
            for collection in collections:
                count = client[db][collection].count_documents({})
                print(f"      └─ {collection} ({count} documents)")
    
    # Check new database
    if NEW_DB_NAME in databases:
        print(f"\n✓ New database '{NEW_DB_NAME}' is ready")
        print(f"✓ Old database '{OLD_DB_NAME}' has been removed" if OLD_DB_NAME not in databases else f"⚠️  Old database '{OLD_DB_NAME}' still exists")
    else:
        print(f"\n✗ New database '{NEW_DB_NAME}' not found")

def main():
    client = connect_mongodb()
    
    print("\nCurrent state:")
    list_databases(client)
    
    # Drop old database
    if not drop_old_database(client):
        print("\n Operation aborted")
        client.close()
        return
    
    # Create new database
    create_new_database(client)
    
    # Verify
    verify_setup(client)
    
    print("\n" + "=" * 80)
    print(" SETUP COMPLETE")
    print("=" * 80)
    print(f"\nNext step: Run quality_kafka_bridge.py to start consuming from quality Kafka")
    
    client.close()

if __name__ == "__main__":
    main()