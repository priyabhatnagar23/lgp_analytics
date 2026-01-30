"""
Real-time Kafka Consumer for CMS Analytics - UPDATED VERSION
Properly extracts data from nested CMS message structure
Added: vod_type extraction from Distribution_Partner_Language
"""

import os
import sys
import json
import logging
import time
from datetime import datetime, timedelta
from typing import Dict, List, Any
from collections import defaultdict

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from pymongo import MongoClient, UpdateOne, ASCENDING, DESCENDING
from pymongo.errors import BulkWriteError
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# ===== CONFIGURATION =====
MONGO_URI = os.getenv('MONGO_URI')
MONGO_DB_NAME = os.getenv('MONGO_DB_NAME', 'updated_cms_analytics')
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092').split(',')
KAFKA_CONSUMER_GROUP = os.getenv('KAFKA_CONSUMER_GROUP', 'cms-analytics-consumer-group')
KAFKA_AUTO_OFFSET_RESET = os.getenv('KAFKA_AUTO_OFFSET_RESET', 'earliest')

# Topics
TOPIC_VIDEO_EVENTS = os.getenv('KAFKA_TOPIC_VIDEO_EVENTS', 'video-player-events-raw')
TOPIC_CONTENT_UPDATE = os.getenv('KAFKA_TOPIC_CONTENT_UPDATE', 'content_update')

# ===== LOGGING SETUP =====
os.makedirs("logs", exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/kafka_consumer.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

# ===== DATA EXTRACTION HELPERS =====
def extract_asset_data(message: Dict) -> Dict:
    """Extract asset data from CMS message structure"""
    data = {}
    
    # Check if data is in nested structure
    if 'data' in message:
        cms_data = message.get('data', {})
        
        # Basic asset info
        data['asset_id'] = cms_data.get('Asset_ID') or cms_data.get('id')
        data['asset_name'] = cms_data.get('Asset_Name')
        data['asset_type'] = cms_data.get('Asset_Type')
        
        # Studio info
        studio = cms_data.get('Studio', {})
        if isinstance(studio, dict):
            data['studio_name'] = studio.get('Studio_Name')
        
        # Metadata
        metadata = cms_data.get('Asset_Detail', {}).get('MetaData', {})
        
        # Rating
        data['rating'] = metadata.get('Rating')
        
        # Country of origin
        country = metadata.get('Country_Of_Origin', {})
        if isinstance(country, dict):
            data['country_of_origin'] = country.get('Country_Name')
        
        # Genres - extract primary genre
        genres = metadata.get('Genres', [])
        if genres and isinstance(genres, list) and len(genres) > 0:
            data['primary_genre'] = genres[0].get('Genre') if isinstance(genres[0], dict) else None
        
        # Release year
        release_year = metadata.get('Release_Year', {})
        if isinstance(release_year, dict):
            data['release_year'] = release_year.get('Year')
        
        # Duration - from Timeline_Markers outro_end_second
        timeline = cms_data.get('Asset_Detail', {}).get('Timeline_Markers', {})
        outro_end = timeline.get('Outro_End_Second')
        if outro_end:
            data['duration_minutes'] = outro_end / 60.0
        
        # Dates - from Asset_Fields
        asset_fields = cms_data.get('Asset_Detail', {}).get('Asset_Fields', {})
        data['start_date'] = asset_fields.get('Start_Date')
        data['end_date'] = asset_fields.get('End_Date')
        
        # Distribution info - Extract VOD types and languages
        distribution = cms_data.get('Distribution', {})
        dist_partner_lang = distribution.get('Distribution_Partner_Language', [])
        
        # Extract unique VOD types and languages
        vod_types = set()
        languages = set()
        
        for dpl in dist_partner_lang:
            if isinstance(dpl, dict):
                # VOD Type
                vod_type_obj = dpl.get('VOD_Type', {})
                if isinstance(vod_type_obj, dict):
                    vod_type = vod_type_obj.get('VOD_Type')
                    if vod_type:
                        vod_types.add(vod_type)
                
                # Language
                lang_obj = dpl.get('Language', {})
                if isinstance(lang_obj, dict):
                    lang_name = lang_obj.get('Name')
                    if lang_name and lang_name != 'Multi Language':
                        languages.add(lang_name)
        
        # Store as comma-separated strings
        data['vod_type'] = ', '.join(sorted(vod_types)) if vod_types else None
        data['primary_language'] = ', '.join(sorted(languages)) if languages else None
        
        # Classification flags - not in CMS data, default to 0
        data['is_premiere'] = 0
        data['is_library'] = 1  # Assume library unless specified
        data['is_subscription_driver'] = 0
        
    else:
        # Fallback: try to get from top-level fields (if already extracted)
        data['asset_id'] = message.get('asset_id') or message.get('assetId') or message.get('id')
        data['asset_name'] = message.get('asset_name') or message.get('assetName') or message.get('name')
        data['asset_type'] = message.get('asset_type') or message.get('assetType') or message.get('type')
        data['studio_name'] = message.get('studio_name') or message.get('studioName')
        data['primary_language'] = message.get('primary_language') or message.get('primaryLanguage')
        data['primary_genre'] = message.get('primary_genre') or message.get('primaryGenre')
        data['vod_type'] = message.get('vod_type') or message.get('vodType')
        data['rating'] = message.get('rating')
        data['duration_minutes'] = message.get('duration_minutes') or message.get('durationMinutes')
        data['start_date'] = message.get('start_date') or message.get('startDate')
        data['end_date'] = message.get('end_date') or message.get('endDate')
        data['release_year'] = message.get('release_year') or message.get('releaseYear')
        data['is_premiere'] = 1 if message.get('is_premiere') or message.get('isPremiere') else 0
        data['is_library'] = 1 if message.get('is_library') or message.get('isLibrary') else 0
        data['is_subscription_driver'] = 1 if message.get('is_subscription_driver') else 0
    
    return data

def extract_rail_data(message: Dict) -> Dict:
    """Extract rail/placement data from CMS message structure"""
    data = {}
    
    if 'data' in message:
        cms_data = message.get('data', {})
        
        # Rail info
        data['rail_id'] = cms_data.get('Rail_ID') or cms_data.get('id')
        data['rail_name'] = cms_data.get('Rail_Name')
        data['rail_type'] = cms_data.get('Rail_Type')
    else:
        # Fallback
        data['rail_id'] = message.get('rail_id') or message.get('railId')
        data['rail_name'] = message.get('rail_name') or message.get('railName')
        data['rail_type'] = message.get('rail_type') or message.get('railType')
    
    return data

# ===== MONGODB CONNECTION =====
class MongoDBHandler:
    """Handles MongoDB operations with connection pooling"""

    def __init__(self):
        self.client = None
        self.db = None
        self.collections = {}

    def connect(self):
        """Connect to MongoDB and initialize collections"""
        try:
            logger.info(f"Connecting to MongoDB: {MONGO_URI}")
            self.client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
            self.db = self.client[MONGO_DB_NAME]

            # Test connection
            self.client.server_info()
            logger.info(f"✓ Connected to MongoDB database: {MONGO_DB_NAME}")

            # Initialize collections
            self.collections = {
                'video_events_raw': self.db['video_events_raw'],
                'content_metadata_raw': self.db['content_metadata_raw']
            }

            # Create indexes
            self._create_indexes()

            return self.db

        except Exception as e:
            logger.error(f"✗ Failed to connect to MongoDB: {e}")
            sys.exit(1)

    def _create_indexes(self):
        """Create necessary indexes for performance"""
        logger.info("Creating indexes...")

        try:
            # video_events_raw indexes
            self.collections['video_events_raw'].create_index('event_id', unique=True)
            self.collections['video_events_raw'].create_index('user_id')
            self.collections['video_events_raw'].create_index('content_id')
            self.collections['video_events_raw'].create_index('session_id')
            self.collections['video_events_raw'].create_index('timestamp')
            self.collections['video_events_raw'].create_index([('event_type', ASCENDING), ('timestamp', DESCENDING)])

            # content_metadata_raw indexes
            self.collections['content_metadata_raw'].create_index('document_id', unique=True)
            self.collections['content_metadata_raw'].create_index('model')
            self.collections['content_metadata_raw'].create_index('asset_id')
            self.collections['content_metadata_raw'].create_index('asset_name')
            self.collections['content_metadata_raw'].create_index('rail_id')
            self.collections['content_metadata_raw'].create_index('studio_name')
            self.collections['content_metadata_raw'].create_index('vod_type')

            logger.info("✓ Indexes created successfully")

        except Exception as e:
            logger.warning(f"Index creation warning: {e}")

    def close(self):
        """Close MongoDB connection"""
        if self.client:
            self.client.close()
            logger.info("MongoDB connection closed")

# ===== KAFKA CONSUMER =====
class KafkaConsumerService:
    """Main Kafka consumer service with real-time processing"""

    def __init__(self, mongo_handler: MongoDBHandler):
        self.mongo = mongo_handler
        self.consumer = None

    def create_consumer(self) -> KafkaConsumer:
        """Create Kafka consumer instance"""
        try:
            logger.info(f"Creating Kafka consumer...")
            logger.info(f"Bootstrap servers: {KAFKA_BOOTSTRAP_SERVERS}")
            logger.info(f"Consumer group: {KAFKA_CONSUMER_GROUP}")
            logger.info(f"Topics: {TOPIC_VIDEO_EVENTS}, {TOPIC_CONTENT_UPDATE}")

            consumer = KafkaConsumer(
                TOPIC_VIDEO_EVENTS,
                TOPIC_CONTENT_UPDATE,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=KAFKA_CONSUMER_GROUP,
                auto_offset_reset=KAFKA_AUTO_OFFSET_RESET,
                enable_auto_commit=True,
                auto_commit_interval_ms=1000,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
                key_deserializer=lambda m: m.decode('utf-8') if m else None,
                session_timeout_ms=30000,
                max_poll_records=100
            )

            logger.info("✓ Kafka consumer created successfully")
            return consumer

        except KafkaError as e:
            logger.error(f"✗ Failed to create Kafka consumer: {e}")
            sys.exit(1)

    def process_video_event(self, message: Dict) -> bool:
        """Process video player event message"""
        try:
            # Create unique event ID
            event_id = f"{message.get('sessionId', 'unknown')}_{message.get('timestamp', 0)}_{message.get('event', 'unknown')}"
            
            # Prepare document
            doc = {
                'event_id': event_id,
                'user_id': message.get('userId', 'unknown'),
                'content_id': message.get('contentId', 'unknown'),
                'video_id': message.get('videoId', 'unknown'),
                'session_id': message.get('sessionId', 'unknown'),
                'event_type': message.get('event', 'unknown'),
                'event_name': message.get('event_name', message.get('event', 'unknown')),
                'timestamp': message.get('timestamp'),
                'received_at': message.get('_received_at'),
                
                # Device/Platform info
                'platform': message.get('platform', 'unknown'),
                'device_model': message.get('deviceModel'),
                'app_version': message.get('appVersion'),
                'os_version': message.get('osVersion'),
                'network_type': message.get('networkType'),
                'player': message.get('player'),
                
                # Payload
                'payload': message.get('payload', {}),
                'details': message.get('details', {}),
                
                # Raw data
                'raw_data': message,
                
                # Processing metadata
                'kafka_partition': message.get('_partition', 0),
                'kafka_offset': message.get('_offset', 0),
                'extracted_at': datetime.now(),
                'updated_at': datetime.now()
            }
            
            # Upsert into MongoDB
            self.mongo.collections['video_events_raw'].update_one(
                {'event_id': event_id},
                {'$set': doc},
                upsert=True
            )
            
            logger.debug(f"✓ Video event stored: {event_id}")
            return True

        except Exception as e:
            logger.error(f"✗ Error processing video event: {e}")
            return False

    def process_content_update(self, message: Dict) -> bool:
        """Process content update message - UPDATED to extract from nested structure"""
        try:
            # Extract document ID
            document_id = message.get('documentId') or message.get('_id') or message.get('id')
            
            if not document_id:
                # Try from nested data
                if 'data' in message:
                    document_id = message['data'].get('documentId')
                
                if not document_id:
                    # Generate ID if missing
                    document_id = f"{message.get('model', 'unknown')}_{datetime.now().timestamp()}"
            
            model = message.get('model', 'unknown')
            
            # Extract data based on model type
            extracted_data = {}
            if model == 'asset':
                extracted_data = extract_asset_data(message)
            elif model == 'rail-placement':
                extracted_data = extract_rail_data(message)
            
            # Prepare document
            doc = {
                'document_id': document_id,
                'model': model,
                
                # Asset fields
                'asset_id': extracted_data.get('asset_id'),
                'asset_name': extracted_data.get('asset_name'),
                'asset_type': extracted_data.get('asset_type'),
                'vod_type': extracted_data.get('vod_type'),  # NEW: VOD type
                
                # Rail fields
                'rail_id': extracted_data.get('rail_id'),
                'rail_name': extracted_data.get('rail_name'),
                'rail_type': extracted_data.get('rail_type'),
                
                # Content details
                'studio_name': extracted_data.get('studio_name'),
                'primary_language': extracted_data.get('primary_language'),
                'primary_genre': extracted_data.get('primary_genre'),
                'country_of_origin': extracted_data.get('country_of_origin'),
                
                # Dates
                'start_date': extracted_data.get('start_date'),
                'end_date': extracted_data.get('end_date'),
                'release_year': extracted_data.get('release_year'),
                
                # Classification flags
                'is_premiere': extracted_data.get('is_premiere', 0),
                'is_library': extracted_data.get('is_library', 0),
                'is_subscription_driver': extracted_data.get('is_subscription_driver', 0),
                
                # Additional metadata
                'rating': extracted_data.get('rating'),
                'duration_minutes': extracted_data.get('duration_minutes'),
                
                # Raw data
                'raw_data': message,
                
                # Processing metadata
                'extracted_at': datetime.now(),
                'updated_at': datetime.now()
            }
            
            # Upsert into MongoDB
            self.mongo.collections['content_metadata_raw'].update_one(
                {'document_id': document_id},
                {'$set': doc},
                upsert=True
            )
            
            # Log with more details
            if model == 'asset':
                logger.debug(f"✓ Asset stored: {doc.get('asset_id')} - {doc.get('asset_name')} "
                           f"(VOD: {doc.get('vod_type')}, Studio: {doc.get('studio_name')})")
            else:
                logger.debug(f"✓ {model} stored: {document_id}")
            
            return True

        except Exception as e:
            logger.error(f"✗ Error processing content update: {e}")
            logger.error(f"Message keys: {message.keys()}")
            return False

    def start_consuming(self):
        """Start consuming messages from Kafka"""
        self.consumer = self.create_consumer()

        logger.info("=" * 80)
        logger.info("KAFKA CONSUMER STARTED - CMS ANALYTICS (UPDATED)")
        logger.info("=" * 80)
        logger.info(f"Database: {MONGO_DB_NAME}")
        logger.info(f"Listening to topics: {[TOPIC_VIDEO_EVENTS, TOPIC_CONTENT_UPDATE]}")
        logger.info("Press Ctrl+C to stop")
        logger.info("=" * 80)

        message_count = {
            TOPIC_VIDEO_EVENTS: 0,
            TOPIC_CONTENT_UPDATE: 0
        }
        
        asset_count = 0
        rail_count = 0
        extracted_count = 0  # Count of assets with extracted data

        try:
            for message in self.consumer:
                topic = message.topic
                value = message.value
                
                if value is None:
                    continue

                # Add partition and offset to message for tracking
                value['_partition'] = message.partition
                value['_offset'] = message.offset

                # Route to appropriate handler
                success = False
                if topic == TOPIC_VIDEO_EVENTS:
                    success = self.process_video_event(value)
                    if success:
                        message_count[topic] += 1
                        
                elif topic == TOPIC_CONTENT_UPDATE:
                    success = self.process_content_update(value)
                    if success:
                        message_count[topic] += 1
                        # Track asset vs rail
                        model = value.get('model', 'unknown')
                        if model == 'asset':
                            asset_count += 1
                            # Check if data was extracted
                            if 'data' in value:
                                extracted_count += 1
                        elif model == 'rail-placement':
                            rail_count += 1

                # Log progress every 50 messages
                total_messages = sum(message_count.values())
                if total_messages % 50 == 0 and total_messages > 0:
                    logger.info(f"📊 Processed {total_messages} messages - "
                              f"Video: {message_count[TOPIC_VIDEO_EVENTS]}, "
                              f"Content: {message_count[TOPIC_CONTENT_UPDATE]} "
                              f"(Assets: {asset_count} [{extracted_count} with data], Rails: {rail_count})")

        except KeyboardInterrupt:
            logger.info("\n🛑 Consumer stopped by user")
        except Exception as e:
            logger.error(f"Consumer error: {e}", exc_info=True)
        finally:
            # Close consumer
            if self.consumer:
                self.consumer.close()
                logger.info("Kafka consumer closed")

            # Print summary
            logger.info("\n" + "=" * 80)
            logger.info("CONSUMER SUMMARY")
            logger.info("=" * 80)
            logger.info(f"Total messages processed: {sum(message_count.values())}")
            logger.info(f"  - Video events: {message_count[TOPIC_VIDEO_EVENTS]}")
            logger.info(f"  - Content updates: {message_count[TOPIC_CONTENT_UPDATE]}")
            logger.info(f"      └─ Assets: {asset_count} ({extracted_count} with full data extraction)")
            logger.info(f"      └─ Rails: {rail_count}")
            logger.info("=" * 80)

# ===== MAIN EXECUTION =====
def main():
    """Main entry point"""
    # Connect to MongoDB
    mongo_handler = MongoDBHandler()
    mongo_handler.connect()

    # Create and start consumer
    consumer_service = KafkaConsumerService(mongo_handler)

    try:
        consumer_service.start_consuming()
    finally:
        mongo_handler.close()

if __name__ == "__main__":
    main()