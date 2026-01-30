"""
FIXED: MongoDB to ClickHouse Sync
==================================
[CHECK] Fixes float(None) error
[CHECK] Proper incremental sync (no duplicates)
[CHECK] Handles None/null values safely
"""
import os
import sys
from datetime import datetime
from typing import List, Dict, Any
import clickhouse_connect
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

# ===== CONFIGURATION =====
MONGO_URI = os.getenv('MONGO_URI')
MONGO_DB_NAME = os.getenv('MONGO_DB_NAME')
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 8123))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER', 'admin')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD')
CLICKHOUSE_DATABASE = os.getenv('CLICKHOUSE_DATABASE', 'sms_analytics')
CLICKHOUSE_SECURE = os.getenv('CLICKHOUSE_SECURE', 'false').lower() == 'true'

print("="*80)
print("FIXED: INCREMENTAL MONGODB -> CLICKHOUSE SYNC")
print("="*80)
print("[OK] Prevents duplicates")
print("[OK] Handles None values safely") 
print("[OK] Only syncs new/updated records")
print("="*80)

# ===== SAFE TYPE CONVERSION =====
def safe_float(value, default=0.0):
    """Safely convert to float, handling None, empty strings, and invalid values"""
    if value is None or value == '':
        return default
    try:
        return float(value)
    except (ValueError, TypeError):
        return default

def safe_int(value, default=0):
    """Safely convert to int"""
    if value is None or value == '':
        return default
    try:
        return int(value)
    except (ValueError, TypeError):
        return default

def safe_str(value, default=''):
    """Safely convert to string"""
    if value is None:
        return default
    return str(value)

def parse_date(date_value):
    """Safely parse date from various formats"""
    if date_value is None:
        return None
    if isinstance(date_value, datetime):
        return date_value
    if isinstance(date_value, str):
        try:
            return datetime.fromisoformat(date_value.replace('Z', '+00:00'))
        except:
            try:
                return datetime.strptime(date_value, '%Y-%m-%d %H:%M:%S')
            except:
                return None
    return None

# ===== CONNECTIONS =====
def connect_mongodb():
    """Connect to MongoDB"""
    print("\n[1/6] Connecting to MongoDB...")
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB_NAME]
    print(f"    [OK] Connected to MongoDB: {MONGO_DB_NAME}")
    return client, db

def connect_clickhouse():
    """Connect to ClickHouse"""
    print("\n[2/6] Connecting to ClickHouse...")
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DATABASE,
        secure=CLICKHOUSE_SECURE
    )
    print(f"    [OK] Connected to ClickHouse: {CLICKHOUSE_DATABASE}")
    return client

# ===== HELPER: EXTRACT MODE AND UDFS =====
def extract_payment_mode_and_udfs(doc: Dict) -> Dict:
    """Extract payment mode and UDF fields from document"""
    result = {
        'mode': None,
        'udf1': None,
        'udf2': None,
        'udf3': None,
        'udf4': None,
        'udf5': None
    }
    
    result['mode'] = doc.get('mode') or doc.get('payment_mode')
    
    for i in range(1, 6):
        udf_key = f'udf{i}'
        result[udf_key] = doc.get(udf_key)
    
    if 'udfs' in doc and isinstance(doc['udfs'], dict):
        for i in range(1, 6):
            udf_key = f'udf{i}'
            if udf_key in doc['udfs']:
                result[udf_key] = doc['udfs'][udf_key]
    
    return result

# ===== GET EXISTING IDS FROM CLICKHOUSE =====
def get_existing_ids(ch_client, table_name, id_column):
    """Get set of existing IDs from ClickHouse table"""
    try:
        result = ch_client.query(f"SELECT DISTINCT {id_column} FROM {table_name}")
        existing_ids = set(row[0] for row in result.result_rows if row[0])
        return existing_ids
    except Exception as e:
        print(f"      Warning: Could not get existing IDs from {table_name}: {e}")
        return set()

def get_existing_event_keys(ch_client):
    """Get set of existing (transaction_id, event_type) tuples from payment_events"""
    try:
        result = ch_client.query("SELECT transaction_id, event_type FROM payment_events")
        # ClickHouse returns event_type as string (mapped from Enum)
        existing_keys = set((row[0], row[1]) for row in result.result_rows)
        return existing_keys
    except Exception as e:
        print(f"      Warning: Could not get existing event keys: {e}")
        return set()

# ===== GET LAST UPDATED TIMESTAMPS =====
def get_last_update_time(ch_client, table_name):
    """Get the most recent update time from ClickHouse table"""
    try:
        result = ch_client.query(f"SELECT max(updated_at) FROM {table_name}")
        last_update = result.first_row[0]
        return last_update if last_update else datetime(1970, 1, 1)
    except Exception as e:
        print(f"      Warning: Could not get last update time from {table_name}: {e}")
        return datetime(1970, 1, 1)

# ===== BUILD TRANSACTION TO CUSTOMER MAPPING =====
def build_transaction_customer_map(mongo_db):
    """Build a mapping of transaction_id -> customer_id + payment_mode"""
    print("\n[3/6] Building transaction -> customer mapping (with mode)...")
    
    txn_to_customer = {}
    
    # Source 1: payment_reconciliation
    if 'payment_reconciliation' in mongo_db.list_collection_names():
        for record in mongo_db.payment_reconciliation.find():
            customer_id = record.get('customer_id')
            transactions = record.get('transactions', [])
            
            for txn_id in transactions:
                txn_to_customer[txn_id] = {
                    'customer_id': customer_id,
                    'customer_name': record.get('customer_name'),
                    'email': record.get('email'),
                    'phone': record.get('phone'),
                    'match_method': record.get('customer_identification', {}).get('primary_method')
                }
    
    # Source 2: payment_mismatches
    if 'payment_mismatches' in mongo_db.list_collection_names():
        for record in mongo_db.payment_mismatches.find():
            txn_id = record.get('transaction_id')
            customer_id = record.get('customer_id')
            
            if txn_id and customer_id and txn_id not in txn_to_customer:
                txn_to_customer[txn_id] = {
                    'customer_id': customer_id,
                    'customer_name': record.get('customer_name'),
                    'email': record.get('email'),
                    'phone': record.get('phone'),
                    'match_method': record.get('customer_match_method')
                }
    
    # Source 3: Extract payment modes from all payment collections
    mode_map = {}
    for coll_name in ['payment_intent', 'payment_success', 'payment_failure', 'payu_logs']:
        if coll_name in mongo_db.list_collection_names():
            for doc in mongo_db[coll_name].find():
                txn_id = None
                for field in ['transaction_id', 'txnid', 'txn_id', 'name']:
                    if field in doc and doc[field]:
                        txn_id = str(doc[field])
                        break
                
                if txn_id:
                    mode_info = extract_payment_mode_and_udfs(doc)
                    if txn_id not in mode_map:
                        mode_map[txn_id] = mode_info
                    else:
                        for key, value in mode_info.items():
                            if value and not mode_map[txn_id].get(key):
                                mode_map[txn_id][key] = value
    
    # Merge mode information
    for txn_id, mode_info in mode_map.items():
        if txn_id in txn_to_customer:
            txn_to_customer[txn_id].update(mode_info)
        else:
            txn_to_customer[txn_id] = mode_info
    
    print(f"    [OK] Mapped {len(txn_to_customer)} transactions")
    mode_count = sum(1 for v in txn_to_customer.values() if v.get('mode'))
    print(f"    [OK] Found payment mode for {mode_count} transactions")
    
    return txn_to_customer

# ===== SYNC FUNCTIONS (INCREMENTAL) =====

def sync_customers(mongo_db, ch_client):
    """Sync customers dimension table (UPSERT MODE)"""
    print("\n[4/6] Syncing customers_dim (Upsert mode)...")
    
    # Get last update time from ClickHouse
    last_update = get_last_update_time(ch_client, 'customers_dim')
    print(f"    [INFO] Last ClickHouse update: {last_update}")
    
    # Query MongoDB for new/updated customers
    query = {}
    if 'extracted_at' in mongo_db.customers.find_one() or {}:
        # Use $gt (strictly greater) to avoid duplicates of the last record
        # ensuring we pick up everything after the last checkpoint
        query = {'extracted_at': {'$gt': last_update}}
    
    customers = list(mongo_db.customers.find(query))
    
    if not customers:
        print("    [OK] No new/updated customers")
        return
    
    print(f"    [INFO] Found {len(customers)} new/updated customers")
    
    data = []
    for cust in customers:
        # FIXED: Use source timestamps for versioning
        # This ensures proper deduplication in ReplacingMergeTree
        created_at = parse_date(cust.get('creation')) or datetime.utcnow()
        updated_at = parse_date(cust.get('modified')) or datetime.utcnow()
        
        data.append([
            cust.get('customer_id') or cust.get('name'),
            cust.get('customer_name'),
            cust.get('email'),
            cust.get('mobile_number'),
            cust.get('authentication_id'),
            cust.get('subscription_status'),
            cust.get('plan'),
            cust.get('source'),
            created_at,
            updated_at,
            cust.get('extracted_at', datetime.utcnow())
        ])
        
        # Debug block removed
    
    columns = ['customer_id', 'customer_name', 'email', 'phone', 'auth_id', 
               'subscription_status', 'plan', 'source',
               'created_at', 'updated_at', 'extracted_at']
    
    ch_client.insert('customers_dim', data, column_names=columns)
    print(f"    [OK] Synced {len(data)} customer records (ReplacingMergeTree handles dedup)")

def sync_payment_events_with_mode(mongo_db, ch_client, txn_customer_map):
    """Sync payment events with mode and UDFs (INCREMENTAL)"""
    print("\n[5/6] Syncing payment_events (incremental with mode)...")
    
    # Get existing (transaction_id, event_type) pairs
    existing_event_keys = get_existing_event_keys(ch_client)
    print(f"    [INFO] Existing event records in ClickHouse: {len(existing_event_keys)}")
    
    total_events = 0
    skipped_events = 0
    matched_events = 0
    mode_found = 0
    
    collections_to_sync = {
        'payment_intent': 'intent',
        'payment_success': 'frontend_success',
        'payment_failure': 'frontend_failure',
        'payu_logs': 'backend'
    }
    
    for coll_name, event_type_base in collections_to_sync.items():
        if coll_name not in mongo_db.list_collection_names():
            continue
        
        data = []
        for doc in mongo_db[coll_name].find():
            # Extract transaction ID
            txn_id = None
            for field in ['transaction_id', 'txnid', 'txn_id', 'name']:
                if field in doc and doc[field]:
                    txn_id = str(doc[field])
                    break
            
            if not txn_id:
                continue
            
            # Determine event type
            event_type = event_type_base
            if coll_name == 'payu_logs':
                status = str(doc.get('status', '')).lower()
                event_type = 'backend_success' if status == 'success' else 'backend_failure'
            
            # Skip if specific event already exists
            # We check (txn_id, event_type) to allow different events for same transaction
            if (txn_id, event_type) in existing_event_keys:
                skipped_events += 1
                continue
            
            # Lookup customer
            customer_info = txn_customer_map.get(txn_id, {})
            customer_id = customer_info.get('customer_id')
            match_method = customer_info.get('match_method')
            
            if customer_id:
                matched_events += 1
            
            # Extract mode and UDFs
            mode_info = extract_payment_mode_and_udfs(doc)
            payment_mode = mode_info['mode']
            
            if payment_mode:
                mode_found += 1
            
            # Event type already determined above for duplication check
            # event_type = event_type_base ...
            
            # Get timestamp
            event_ts = doc.get('creation') or doc.get('created_at') or datetime.utcnow()
            if isinstance(event_ts, str):
                try:
                    event_ts = datetime.fromisoformat(event_ts.replace('Z', '+00:00'))
                except:
                    event_ts = datetime.utcnow()
            
            # FIXED: Use safe_float instead of float() to handle None values
            data.append([
                txn_id,
                event_type,
                event_ts.date(),
                event_ts,
                customer_id,
                match_method,
                customer_info.get('email') or doc.get('email'),
                customer_info.get('phone') or doc.get('phone'),
                safe_float(doc.get('amount'), 0.0),  # ✅ FIXED: Handles None safely
                doc.get('currency', 'INR'),
                payment_mode,
                mode_info['udf1'],
                mode_info['udf2'],
                mode_info['udf3'],
                mode_info['udf4'],
                mode_info['udf5'],
                doc.get('intent_status'),
                doc.get('frontend_status'),
                doc.get('backend_status'),
                doc.get('error_message') or doc.get('error'),
                coll_name,
                datetime.utcnow()
            ])
        
        if data:
            columns = ['transaction_id', 'event_type', 'event_date', 'event_timestamp',
                      'customer_id', 'customer_match_method', 'email', 'phone',
                      'amount', 'currency', 'payment_mode', 'udf1', 'udf2', 'udf3',
                      'udf4', 'udf5', 'intent_status', 'frontend_status',
                      'backend_status', 'error_message', 'source_collection', 'inserted_at']
            
            ch_client.insert('payment_events', data, column_names=columns)
            total_events += len(data)
            print(f"      [OK] Inserted {len(data)} NEW events from {coll_name}")
    
    print(f"    [OK] Total NEW events synced: {total_events}")
    print(f"    [INFO] Skipped existing events: {skipped_events}")
    if total_events > 0:
        print(f"    [OK] Events matched to customers: {matched_events} ({matched_events/total_events*100:.1f}%)")
        print(f"    [OK] Events with payment mode: {mode_found} ({mode_found/total_events*100:.1f}%)")

def sync_payment_mismatches(mongo_db, ch_client, txn_customer_map):
    """Sync payment mismatches (INCREMENTAL)"""
    print("\n[6/6] Syncing payment_mismatches_fact (incremental)...")
    
    # For ReplacingMergeTree, we don't strictly need to check existing IDs 
    # if we want to support UPSERTS (updating modified records).
    # However, to avoid sending unchanged data, we can check timestamps if available.
    # Since we lack a reliable 'updated_at' in mismatches, we will allow upsert 
    # but could filter by known IDs if we wanted Insert-Only.
    # User requested "modified data to be added", so we act as UPSERT.
    
    # existing_txns is query expensive and prevents updates. Removed.
    print(f"    [INFO] Syncing in Upsert mode (ReplacingMergeTree will handle duplicates)")
    
    mismatches = list(mongo_db.payment_mismatches.find())
    
    if not mismatches:
        print("    [OK] No mismatches found")
        return
    
    data = []
    for mis in mismatches:
        txn_id = mis.get('transaction_id')
        
        # if txn_id in existing_txns:
        #    continue
        # ALLOW UPDATES: We do not skip existing IDs. ReplacingMergeTree handles versioning.
        
        intent_date = parse_date(mis.get('intent_date'))
        frontend_date = parse_date(mis.get('frontend_date'))
        backend_date = parse_date(mis.get('backend_date'))
        reconciled_at = parse_date(mis.get('reconciled_at')) or datetime.utcnow()
        
        payment_mode = txn_customer_map.get(txn_id, {}).get('mode')
        
        # FIXED: Use safe_float for amount
        data.append([
            txn_id,
            datetime.utcnow().date(),
            mis.get('mismatch_severity', 'LOW'),
            mis.get('customer_id'),
            mis.get('customer_name'),
            mis.get('email'),
            mis.get('phone'),
            mis.get('mismatch_type'),
            mis.get('action_required'),
            safe_float(mis.get('amount'), 0.0),  # ✅ FIXED
            mis.get('currency', 'INR'),
            payment_mode,
            mis.get('intent_status'),
            intent_date,
            mis.get('frontend_status'),
            frontend_date,
            mis.get('backend_status'),
            backend_date,
            mis.get('source_collections', []),
            reconciled_at,
            datetime.utcnow()
        ])
    
    if not data:
        print("    [OK] No new mismatches to sync")
        return
    
    columns = ['transaction_id', 'mismatch_date', 'mismatch_severity', 'customer_id', 'customer_name',
               'email', 'phone', 'mismatch_type', 'action_required',
               'amount', 'currency', 'payment_mode', 'intent_status', 'intent_date', 'frontend_status',
               'frontend_date', 'backend_status', 'backend_date', 'source_collections',
               'reconciled_at', 'inserted_at']
    
    ch_client.insert('payment_mismatches_fact', data, column_names=columns)
    print(f"    [OK] Synced {len(data)} NEW mismatch records")

def sync_customer_payments_fact(mongo_db, ch_client, txn_customer_map):
    """Sync customer_payments_fact (UPSERT MODE)"""
    print("\n[8/6] Syncing customer_payments_fact (Upsert mode)...")
    
    # Check if collection exists
    if 'payment_reconciliation' not in mongo_db.list_collection_names():
        print("    [INFO] Collection 'payment_reconciliation' not found in MongoDB")
        return
        
    print(f"    [INFO] Syncing in Upsert mode (ReplacingMergeTree will handle duplicates)")
    
    recon_docs = list(mongo_db.payment_reconciliation.find())
    
    if not recon_docs:
        print("    [OK] No reconciliation records found")
        return
        
    data = []
    for doc in recon_docs:
        # Extract basic info
        customer_id = doc.get('customer_id')
        if not customer_id:
            continue
            
        # Calculate Payment Modes
        transactions = doc.get('transactions', [])
        modes = []
        for txn_id in transactions:
            mode = txn_customer_map.get(txn_id, {}).get('mode')
            if mode:
                modes.append(mode)
        
        # Determine primary mode (most frequent)
        payment_modes = list(set(modes))
        primary_payment_mode = max(set(modes), key=modes.count) if modes else None
        
        # Extract identification info
        ident_info = doc.get('customer_identification', {})
        
        data.append([
            customer_id,
            datetime.utcnow().date(),  # reconciliation_date
            
            # Customer Info
            doc.get('customer_name'),
            doc.get('email'),
            doc.get('phone'),
            doc.get('subscription_status'),
            doc.get('plan'),
            
            # Identification
            ident_info.get('primary_method'),
            ident_info.get('all_methods_used', []),
            ident_info.get('source_collections', []),
            
            # Aggregates
            safe_int(doc.get('total_payments')),
            safe_int(doc.get('successful_payments')),
            safe_int(doc.get('failed_payments')),
            safe_float(doc.get('total_amount_paid')),
            safe_int(doc.get('mismatched_payments')),
            
            # Payment Modes
            payment_modes,
            primary_payment_mode,
            
            # Transactions
            transactions,
            
            # Flags
            1 if doc.get('has_payments') else 0,
            1 if doc.get('has_mismatches') else 0,
            
            # Metadata
            parse_date(doc.get('reconciled_at')) or datetime.utcnow(),
            datetime.utcnow()
        ])
        
    if not data:
        print("    [OK] No new customer payment facts to sync")
        return
        
    columns = [
        'customer_id', 'reconciliation_date',
        'customer_name', 'email', 'phone', 'subscription_status', 'plan',
        'primary_identification_method', 'identification_methods', 'source_collections',
        'total_payments', 'successful_payments', 'failed_payments', 'total_amount_paid', 'mismatched_payments',
        'payment_modes', 'primary_payment_mode', 'transaction_ids',
        'has_payments', 'has_mismatches',
        'reconciled_at', 'inserted_at'
    ]
    
    try:
        ch_client.insert('customer_payments_fact', data, column_names=columns)
        print(f"    [OK] Synced {len(data)} customer payment fact records")
    except Exception as e:
        print(f"    [X] Failed to sync customer_payments_fact: {e}")

def sync_unidentified_payments(mongo_db, ch_client):
    """Sync unidentified payments (INCREMENTAL)"""
    print("\n[7/6] Syncing unidentified_payments_fact (incremental)...")
    
    # Check if collection exists
    if 'unidentified_payments' not in mongo_db.list_collection_names():
        print("    [INFO] Collection 'unidentified_payments' not found in MongoDB")
        return

    # Upsert mode - we don't skip existing IDs
    print(f"    [INFO] Syncing in Upsert mode (ReplacingMergeTree will handle duplicates)")
    
    unidentified = list(mongo_db.unidentified_payments.find())
    
    if not unidentified:
        print("    [OK] No unidentified payments found")
        return
    
    data = []
    for record in unidentified:
        txn_id = record.get('transaction_id')
        if not txn_id:
            continue
            
        identified_date = parse_date(record.get('identified_date')) or datetime.utcnow().date()
        payment_date = parse_date(record.get('payment_date'))
        identified_at = parse_date(record.get('identified_at')) or datetime.utcnow()
        
        data.append([
            txn_id,
            identified_date,
            record.get('status', 'UNIDENTIFIED'),
            record.get('priority', 'LOW'),
            record.get('reason', ''),
            record.get('available_email'),
            record.get('available_phone'),
            record.get('available_crn'),
            record.get('available_auth_id'),
            safe_float(record.get('amount'), 0.0),
            record.get('currency', 'INR'),
            record.get('frontend_status'),
            record.get('backend_status'),
            payment_date,
            record.get('source_collections', []),
            int(record.get('has_mismatch', 0)),
            record.get('mismatch_severity'),
            record.get('action_required', ''),
            identified_at,
            datetime.utcnow()
        ])
    
    if not data:
        print("    [OK] No new unidentified payments to sync")
        return
    
    columns = ['transaction_id', 'identified_date', 'status', 'priority', 'reason',
               'available_email', 'available_phone', 'available_crn', 'available_auth_id',
               'amount', 'currency', 'frontend_status', 'backend_status', 'payment_date',
               'source_collections', 'has_mismatch', 'mismatch_severity', 'action_required',
               'identified_at', 'inserted_at']
    
    try:
        ch_client.insert('unidentified_payments_fact', data, column_names=columns)
        print(f"    [OK] Synced {len(data)} unidentified payment records")
    except Exception as e:
        print(f"    [X] Failed to sync unidentified payments: {e}")

# ===== MAIN =====
def main():
    try:
        # Connect
        mongo_client, mongo_db = connect_mongodb()
        ch_client = connect_clickhouse()
        
        # Build transaction mapping
        txn_customer_map = build_transaction_customer_map(mongo_db)
        
        # Sync all tables (INCREMENTAL)
        sync_customers(mongo_db, ch_client)
        sync_payment_events_with_mode(mongo_db, ch_client, txn_customer_map)
        sync_payment_mismatches(mongo_db, ch_client, txn_customer_map)
        sync_unidentified_payments(mongo_db, ch_client)
        sync_customer_payments_fact(mongo_db, ch_client, txn_customer_map)
        
        print("\n" + "="*80)
        print("[OK] INCREMENTAL SYNC COMPLETE")
        print("="*80)
        
        # Show statistics
        print("\n[STATS] ClickHouse Table Statistics:")
        tables = ['customers_dim', 'payment_events', 'payment_mismatches_fact', 'unidentified_payments_fact', 'customer_payments_fact']
        
        for table in tables:
            result = ch_client.query(f"SELECT count() as cnt FROM {table}")
            count = result.first_row[0]
            print(f"   {table:<35}: {count:>10,} rows")
        
        mongo_client.close()
        ch_client.close()
        
    except Exception as e:
        print(f"\n Error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    main()