import os
import sys
import time
import json
import logging
from datetime import datetime
from typing import List, Dict, Any, Optional

import requests
from pymongo import MongoClient, UpdateOne
from pymongo.errors import BulkWriteError
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# ===== CONFIGURATION =====
ERPNEXT_BASE_URL = os.getenv('ERPNEXT_BASE_URL', 'https://sms-dev.lionsgateplay.net')
ERPNEXT_TOKEN = os.getenv('ERPNEXT_TOKEN')
MONGO_URI = os.getenv('MONGO_URI', 'mongodb://localhost:27017')
MONGO_DB_NAME = os.getenv('MONGO_DB_NAME', 'sms_analytics')
API_RATE_LIMIT = int(os.getenv('API_RATE_LIMIT', 5))
BATCH_SIZE = int(os.getenv('BATCH_SIZE', 100))

# ===== LOGGING SETUP =====
os.makedirs("logs", exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/sms_extraction.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

# ===== HELPER FUNCTIONS =====
def safe_float(value, default=0.0):
    """Safely convert to float, handling None and empty strings"""
    if value is None or value == '':
        return default
    try:
        return float(value)
    except (ValueError, TypeError):
        return default

def safe_int(value, default=0):
    """Safely convert to int, handling None and empty strings"""
    if value is None or value == '':
        return default
    try:
        return int(value)
    except (ValueError, TypeError):
        return default

def clean_document(doc: Dict) -> Dict:
    """
    Clean and prepare document for MongoDB
    - Adds extraction timestamp
    - Keeps ALL original fields as-is
    - Removes None values from top level only (MongoDB optimization)
    """
    # Add metadata
    doc['extracted_at'] = datetime.utcnow()
    
    # Remove None from top level ONLY (keep nested None values)
    # This is optional - MongoDB handles None fine, but reduces storage
    cleaned = {k: v for k, v in doc.items() if v is not None}
    
    return cleaned

# ===== MONGODB CONNECTION =====
class MongoDBConnection:
    """Manages MongoDB connection"""
    
    def __init__(self):
        self.client = None
        self.db = None
        
    def connect(self):
        """Connect to MongoDB"""
        try:
            logger.info(f"Connecting to MongoDB: {MONGO_URI}")
            
            self.client = MongoClient(
                MONGO_URI,
                serverSelectionTimeoutMS=5000
            )
            
            self.db = self.client[MONGO_DB_NAME]
            
            # Test connection
            self.client.server_info()
            logger.info(f" Connected to MongoDB database: {MONGO_DB_NAME}")
            
            return self.db
            
        except Exception as e:
            logger.error(f" Failed to connect to MongoDB: {e}")
            sys.exit(1)
    
    def close(self):
        """Close MongoDB connection"""
        if self.client:
            self.client.close()
            logger.info("MongoDB connection closed")

# ===== ERPNEXT API CLIENT =====
class ERPNextAPI:
    """Handles all ERPNext API requests with rate limiting and error handling"""
    
    def __init__(self):
        self.base_url = ERPNEXT_BASE_URL
        self.token = ERPNEXT_TOKEN
        self.headers = {
            'Authorization': self.token,
            'Content-Type': 'application/json'
        }
        self.session = requests.Session()
        self.last_request_time = 0
        self.rate_limit_delay = 1.0 / API_RATE_LIMIT
        
        if not self.token:
            logger.error(" ERPNEXT_TOKEN not found in environment variables")
            sys.exit(1)
    
    def _rate_limit(self):
        """Enforce rate limiting between API calls"""
        elapsed = time.time() - self.last_request_time
        if elapsed < self.rate_limit_delay:
            sleep_time = self.rate_limit_delay - elapsed
            time.sleep(sleep_time)
        self.last_request_time = time.time()
    
    def _make_request(self, endpoint: str, params: Dict = None, retry: int = 3) -> Optional[Dict]:
        """Make HTTP request with retry logic"""
        url = f"{self.base_url}{endpoint}"
        
        for attempt in range(retry):
            try:
                self._rate_limit()
                
                logger.debug(f"API Request: {url}")
                response = self.session.get(url, headers=self.headers, params=params, timeout=30)
                
                if response.status_code == 200:
                    return response.json()
                elif response.status_code == 401:
                    logger.error(" Authentication failed. Check your token.")
                    return None
                elif response.status_code == 404:
                    logger.warning(f" Endpoint not found: {url}")
                    return None
                elif response.status_code == 429:
                    logger.warning(f" Rate limit hit, waiting 10 seconds...")
                    time.sleep(10)
                    continue
                else:
                    logger.warning(f" Unexpected status code {response.status_code}: {response.text}")
                    
            except requests.exceptions.Timeout:
                logger.warning(f" Request timeout (attempt {attempt + 1}/{retry})")
                time.sleep(5)
            except requests.exceptions.ConnectionError:
                logger.warning(f" Connection error (attempt {attempt + 1}/{retry})")
                time.sleep(5)
            except Exception as e:
                logger.error(f" Request failed: {e}")
                
        return None
    
    def get_doctype_list(self, doctype: str, fields: List[str] = None, 
                        filters: Dict = None, limit: int = None) -> List[Dict]:

        endpoint = f"/api/v1/resource/{doctype}"
        
        params = {}
        
        # ALWAYS fetch ALL fields unless specific fields requested
        if fields:
            params['fields'] = json.dumps(fields)
        else:
            params['fields'] = '["*"]'  # This gets ALL fields
        
        if filters:
            params['filters'] = json.dumps(filters)
        
        if limit:
            params['limit_page_length'] = limit
        else:
            params['limit_page_length'] = BATCH_SIZE
        
        logger.info(f" Fetching {doctype} (limit: {params['limit_page_length']})")
        
        result = self._make_request(endpoint, params)
        
        if result and 'data' in result:
            records = result['data']
            logger.info(f" Fetched {len(records)} records from {doctype}")
            return records
        else:
            logger.warning(f" No data returned for {doctype}")
            return []

# ===== UNIVERSAL EXTRACTOR =====
class UniversalExtractor:
    """
    Universal extractor that stores ALL fields from any DocType
    NO field filtering - everything goes to MongoDB
    """
    
    def __init__(self, api: ERPNextAPI, db, collection_name: str, doctype: str, 
                 unique_key: str = 'name', limit: int = 1000):
        self.api = api
        self.collection = db[collection_name]
        self.doctype = doctype
        self.unique_key = unique_key
        self.limit = limit
        
        # Create sparse unique index (allows multiple null values)
        # Sparse indexes exclude documents where the indexed field is null
        try:
            self.collection.create_index(unique_key, unique=True, sparse=True)
        except Exception as e:
            # If index exists with different settings, drop it and recreate
            logger.warning(f" Index creation failed, attempting to drop and recreate: {e}")
            try:
                self.collection.drop_index(f"{unique_key}_1")
                self.collection.create_index(unique_key, unique=True, sparse=True)
                logger.info(f"✓ Index recreated successfully on {unique_key}")
            except Exception as drop_error:
                logger.error(f" Failed to recreate index: {drop_error}")
                raise
        
    def extract(self) -> int:
        """Extract ALL data from DocType and store in MongoDB"""
        logger.info(f" Starting {self.doctype} extraction...")
        
        # Fetch ALL records with ALL fields
        records = self.api.get_doctype_list(
            doctype=self.doctype,
            fields=None,  # Get ALL fields
            limit=self.limit
        )
        
        if not records:
            logger.warning(f" No {self.doctype} records found")
            return 0
        
        bulk_operations = []
        
        for record in records:
            # Store COMPLETE record as-is
            # Only add extraction timestamp
            doc = dict(record)  # Copy all fields
            doc['extracted_at'] = datetime.utcnow()
            
            # Upsert operation
            bulk_operations.append(
                UpdateOne(
                    {self.unique_key: doc.get(self.unique_key)},
                    {'$set': doc},
                    upsert=True
                )
            )
        
        # Execute bulk write
        try:
            result = self.collection.bulk_write(bulk_operations, ordered=False)
            logger.info(f" {self.doctype} extraction complete:")
            logger.info(f"   - Inserted: {result.upserted_count}")
            logger.info(f"   - Updated: {result.modified_count}")
            logger.info(f"   - Total processed: {result.upserted_count + result.modified_count}")
            
            # Show sample field count
            if records:
                field_count = len(records[0].keys())
                logger.info(f"   - Fields per record: {field_count}")
            
            return result.upserted_count + result.modified_count
            
        except BulkWriteError as e:
            logger.error(f" Bulk write error: {e.details}")
            # Continue processing even if some records fail
            return 0

# ===== MAIN EXECUTION =====
def main():
    """Main execution function"""
    logger.info("=" * 80)
    logger.info("SMS DATA EXTRACTION STARTED - COMPLETE FIELD EXTRACTION")
    logger.info("=" * 80)
    
    start_time = time.time()
    total_records = 0
    
    # Connect to MongoDB
    mongo = MongoDBConnection()
    db = mongo.connect()
    
    # Initialize API client
    api = ERPNextAPI()
    
    # DocTypes to extract (ALL fields will be extracted)
    doctypes_config = [
        {
            'doctype': 'Customer',
            'collection': 'customers',
            'unique_key': 'name',
            'limit': 1000
        },
        {
            'doctype': 'Item',
            'collection': 'subscription_plans',
            'unique_key': 'name',
            'limit': 1000
        },
        {
            'doctype': 'PayU Frontend Success Response',
            'collection': 'payment_success',
            'unique_key': 'name',
            'limit': 1000
        },
        {
            'doctype': 'PayU Frontend Failure Response',
            'collection': 'payment_failure',
            'unique_key': 'name',
            'limit': 1000
        },
        {
            'doctype': 'PayU Payment Intent',
            'collection': 'payment_intent',
            'unique_key': 'name',
            'limit': 1000
        },
        {
            'doctype': 'PayU Success and Failure Log',
            'collection': 'payu_logs',
            'unique_key': 'name',
            'limit': 1000
        }
    ]
    
    try:
        # Extract all DocTypes
        for config in doctypes_config:
            extractor = UniversalExtractor(
                api=api,
                db=db,
                collection_name=config['collection'],
                doctype=config['doctype'],
                unique_key=config['unique_key'],
                limit=config['limit']
            )
            
            records_processed = extractor.extract()
            total_records += records_processed
            
            # Small delay between DocTypes
            time.sleep(1)
        
        # Summary
        elapsed_time = time.time() - start_time
        logger.info("=" * 80)
        logger.info(" EXTRACTION COMPLETE")
        logger.info(f" Total records processed: {total_records}")
        logger.info(f" Time taken: {elapsed_time:.2f} seconds")
        logger.info(f" Database: {MONGO_DB_NAME}")
        logger.info("=" * 80)
        
        # Show collections created
        logger.info("\n MongoDB Collections Created:")
        for config in doctypes_config:
            count = db[config['collection']].count_documents({})
            logger.info(f"   - {config['collection']}: {count:,} documents")
        
    except KeyboardInterrupt:
        logger.warning(" Extraction interrupted by user")
    except Exception as e:
        logger.error(f" Extraction failed: {e}", exc_info=True)
    finally:
        mongo.close()

if __name__ == "__main__":
    main()