import os
import re
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

client = MongoClient(os.getenv('MONGO_URI'))
db = client[os.getenv('MONGO_DB_NAME')]

# Target collections
RECONCILIATION_COLLECTION = 'payment_reconciliation'
MISMATCHES_COLLECTION = 'payment_mismatches'
UNIDENTIFIED_COLLECTION = 'unidentified_payments'  

print("="*80)
print("PAYMENT RECONCILIATION SYSTEM - FINAL VERSION")
print("="*80)
print(f"Source collections: customers, payment_*, payu_logs")
print(f"Target collections:")
print(f"  - {RECONCILIATION_COLLECTION} (customer-centric view)")
print(f"  - {MISMATCHES_COLLECTION} (transaction-level mismatches)")
print(f"  - {UNIDENTIFIED_COLLECTION} (unidentified payments)")
print("="*80)

def build_customer_lookup():
    """
    Build comprehensive lookup table from customers collection
    Returns: {email -> CRN, phone -> CRN, auth_id -> CRN}
    """
    print("\n STEP 1: Building customer lookup table...")
    
    lookup = {
        'email_to_crn': {},
        'phone_to_crn': {},
        'auth_to_crn': {},
        'crn_info': {},
        'all_crns': set()  # Track all valid CRNs
    }
    
    for customer in db.customers.find():
        crn = customer.get('name') or customer.get('customer_id')
        if not crn:
            continue
        
        # Track all valid CRNs
        lookup['all_crns'].add(crn)
        
        # Store customer info
        lookup['crn_info'][crn] = {
            'name': customer.get('customer_name'),
            'email': customer.get('email'),
            'phone': customer.get('mobile_number'),
            'auth_id': customer.get('authentication_id'),
            'subscription_status': customer.get('subscription_status'),
            'plan': customer.get('plan')
        }
        
        # Email mapping
        email = customer.get('email')
        if email:
            lookup['email_to_crn'][email.strip().lower()] = crn
        
        # Phone mapping (normalize)
        phone = customer.get('mobile_number')
        if phone:
            clean_phone = re.sub(r'[\s\-\+\(\)]', '', str(phone))
            if clean_phone.startswith('91') and len(clean_phone) > 10:
                clean_phone = clean_phone[-10:]  # Last 10 digits
            lookup['phone_to_crn'][clean_phone] = crn
        
        # Auth ID mapping
        auth_id = customer.get('authentication_id')
        if auth_id:
            lookup['auth_to_crn'][auth_id] = crn
    
    print(f"    ✓ Indexed {len(lookup['crn_info'])} customers")
    print(f"    ✓ Email mappings: {len(lookup['email_to_crn'])}")
    print(f"    ✓ Phone mappings: {len(lookup['phone_to_crn'])}")
    print(f"    ✓ Auth ID mappings: {len(lookup['auth_to_crn'])}")
    
    return lookup

# ===== STEP 2: EXTRACT IDENTIFIERS FROM ANY DOCUMENT =====
def extract_identifiers(doc: Dict, exclude_invalid_crns: set = None) -> Dict:
    """
    Extract ALL possible identifiers from a document
    Searches ALL fields recursively
    NOW: Validates CRNs against known customer list
    """
    identifiers = {
        'crn': None,
        'email': None,
        'phone': None,
        'txn_id': None,
        'auth_id': None
    }
    
    # Patterns
    CRN_PATTERN = re.compile(r'CRN-\d{2}-\d{7,9}', re.IGNORECASE)
    EMAIL_PATTERN = re.compile(r'[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}')
    PHONE_PATTERN = re.compile(r'(\+91)?[\s-]?[6-9]\d{9}')
    TXN_PATTERN = re.compile(r'TXN[_\-A-Z0-9]+', re.IGNORECASE)
    AUTH_PATTERN = re.compile(r'[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}', re.IGNORECASE)
    
    exclude_invalid_crns = exclude_invalid_crns or set()
    
    def search_recursive(obj, depth=0):
        """Recursively search for patterns"""
        if depth > 5:
            return
        
        if isinstance(obj, dict):
            for key, value in obj.items():
                search_recursive(value, depth + 1)
        elif isinstance(obj, list):
            for item in obj:
                search_recursive(item, depth + 1)
        elif isinstance(obj, str):
            # CRN - VALIDATE against known customers
            if not identifiers['crn']:
                crn_match = CRN_PATTERN.search(obj)
                if crn_match:
                    found_crn = crn_match.group(0)
                    # Only accept if it's a valid CRN (exists in customers)
                    if found_crn not in exclude_invalid_crns:
                        identifiers['crn'] = found_crn
            
            # Email
            if not identifiers['email'] and EMAIL_PATTERN.search(obj):
                identifiers['email'] = EMAIL_PATTERN.search(obj).group(0).lower()
            
            # Phone
            if not identifiers['phone'] and PHONE_PATTERN.search(obj):
                phone = PHONE_PATTERN.search(obj).group(0)
                identifiers['phone'] = re.sub(r'[\s\-\+\(\)]', '', phone)
            
            # Transaction ID
            if not identifiers['txn_id'] and TXN_PATTERN.search(obj):
                identifiers['txn_id'] = TXN_PATTERN.search(obj).group(0)
            
            # Auth ID
            if not identifiers['auth_id'] and AUTH_PATTERN.search(obj):
                identifiers['auth_id'] = AUTH_PATTERN.search(obj).group(0)
    
    search_recursive(doc)
    
    # Normalize phone
    if identifiers['phone']:
        phone = identifiers['phone']
        if phone.startswith('91') and len(phone) > 10:
            identifiers['phone'] = phone[-10:]
    
    return identifiers

# ===== STEP 3: RESOLVE CUSTOMER ID (FIXED) =====
def resolve_customer(identifiers: Dict, lookup: Dict) -> Tuple[Optional[str], str, Dict]:
    """
    FIXED: Resolve customer ID with VALIDATION
    Priority: Email/Phone/Auth FIRST, then CRN validation
    """
    match_details = {}
    
    # Strategy 1: Email lookup (HIGHEST PRIORITY NOW)
    if identifiers['email']:
        crn = lookup['email_to_crn'].get(identifiers['email'])
        if crn:
            return crn, 'email_match', {'email': identifiers['email']}
    
    # Strategy 2: Phone lookup
    if identifiers['phone']:
        crn = lookup['phone_to_crn'].get(identifiers['phone'])
        if crn:
            return crn, 'phone_match', {'phone': identifiers['phone']}
    
    # Strategy 3: Auth ID lookup
    if identifiers['auth_id']:
        crn = lookup['auth_to_crn'].get(identifiers['auth_id'])
        if crn:
            return crn, 'auth_match', {'auth_id': identifiers['auth_id']}
    
    # Strategy 4: Direct CRN (ONLY if it exists in customer database)
    if identifiers['crn']:
        crn = identifiers['crn']
        if crn in lookup['crn_info']:
            return crn, 'direct_crn', {'source': 'document'}
    
    # Strategy 5: Unresolved
    return None, 'unresolved', {
    'available_identifiers': identifiers,  # Not filtered!
    'has_any_identifier': any(v for k, v in identifiers.items() if k != 'txn_id')
    }

# ===== STEP 4: PROCESS ALL PAYMENT COLLECTIONS =====
def process_payments(lookup: Dict):
    """
    Process all payment-related collections
    """
    print("\n STEP 2: Processing payment collections...")
    
    # Find invalid CRNs (CRNs that don't exist in customer database)
    invalid_crns = set()
    for coll_name in ['payment_intent', 'payment_success', 'payment_failure', 'payu_logs']:
        if coll_name in db.list_collection_names():
            for doc in db[coll_name].find():
                temp_ids = extract_identifiers(doc)
                if temp_ids['crn'] and temp_ids['crn'] not in lookup['all_crns']:
                    invalid_crns.add(temp_ids['crn'])
    
    if invalid_crns:
        print(f"      Found {len(invalid_crns)} invalid/placeholder CRNs: {invalid_crns}")
        print(f"      These will be ignored during resolution")
    
    # Payment registry (keyed by transaction_id)
    payments = {}
    
    # Statistics
    stats = {
        'total_records': 0,
        'unique_transactions': 0,
        'resolution': {
            'email_match': 0,
            'phone_match': 0,
            'auth_match': 0,
            'direct_crn': 0,
            'unresolved': 0
        }
    }
    
    # Collections to process
    collections_config = [
        ('payment_intent', 'intent'),
        ('payment_success', 'frontend_success'),
        ('payment_failure', 'frontend_failure'),
        ('payu_logs', 'backend')
    ]
    
    for coll_name, data_type in collections_config:
        if coll_name not in db.list_collection_names():
            print(f"     Collection '{coll_name}' not found, skipping")
            continue
        
        print(f"     Processing {coll_name}...")
        count = 0
        
        for doc in db[coll_name].find():
            stats['total_records'] += 1
            
            # Extract identifiers (excluding invalid CRNs)
            ids = extract_identifiers(doc, exclude_invalid_crns=invalid_crns)
            
            # Must have transaction ID
            txn_id = ids['txn_id']
            if not txn_id:
                continue
            
            # Initialize payment record
            if txn_id not in payments:
                stats['unique_transactions'] += 1
                payments[txn_id] = {
                    'transaction_id': txn_id,
                    'customer_id': None,
                    'customer_match_method': None,
                    'customer_match_details': {},
                    'email': None,
                    'phone': None,
                    'amount': 0,
                    'currency': 'INR',
                    
                    'intent_status': None,
                    'intent_date': None,
                    'frontend_status': None,
                    'frontend_date': None,
                    'frontend_error': None,
                    'backend_status': None,
                    'backend_date': None,
                    'backend_error': None,
                    
                    'has_mismatch': False,
                    'mismatch_type': None,
                    'mismatch_severity': None,
                    
                    'source_collections': [],
                    'all_identifiers_found': [],
                    'raw_documents': {}
                }
            
            payment = payments[txn_id]
            
            # Resolve customer (only if not already resolved)
            if not payment['customer_id']:
                crn, method, details = resolve_customer(ids, lookup)
                if crn:
                    payment['customer_id'] = crn
                    payment['customer_match_method'] = method
                    payment['customer_match_details'] = details
                    stats['resolution'][method] += 1
            
            # Store identifiers
            payment['all_identifiers_found'].append({
                'source': coll_name,
                'crn': ids['crn'],
                'email': ids['email'],
                'phone': ids['phone'],
                'auth_id': ids['auth_id']
            })
            
            # Update fields
            payment['email'] = payment['email'] or ids['email']
            payment['phone'] = payment['phone'] or ids['phone']
            
            # Update based on data type
            if data_type == 'intent':
                payment['intent_status'] = 'initiated'
                payment['intent_date'] = doc.get('creation') or doc.get('created_at')
                payment['amount'] = payment['amount'] or doc.get('amount', 0)
            
            elif data_type == 'frontend_success':
                payment['frontend_status'] = 'success'
                payment['frontend_date'] = doc.get('creation') or doc.get('created_at')
                payment['amount'] = payment['amount'] or doc.get('amount', 0)
            
            elif data_type == 'frontend_failure':
                payment['frontend_status'] = 'failed'
                payment['frontend_date'] = doc.get('creation') or doc.get('created_at')
                payment['frontend_error'] = doc.get('error_message') or doc.get('error')
                payment['amount'] = payment['amount'] or doc.get('amount', 0)
            
            elif data_type == 'backend':
                backend_status = str(doc.get('status', '')).lower()
                payment['backend_status'] = backend_status
                payment['backend_date'] = doc.get('creation') or doc.get('created_at')
                payment['backend_error'] = doc.get('error_message') or doc.get('error')
                payment['amount'] = payment['amount'] or doc.get('amount', 0)
            
            if coll_name not in payment['source_collections']:
                payment['source_collections'].append(coll_name)
            
            payment['raw_documents'][coll_name] = doc
            count += 1
        
        print(f"       ✓ Processed {count} records")
    
    # Count unresolved
    unresolved_count = sum(1 for p in payments.values() if not p['customer_id'])
    stats['resolution']['unresolved'] = unresolved_count
    
    print(f"\n     Processing Summary:")
    print(f"      Total records: {stats['total_records']}")
    print(f"      Unique transactions: {stats['unique_transactions']}")
    print(f"\n     Customer ID Resolution:")
    for method, count in stats['resolution'].items():
        percentage = (count / stats['unique_transactions'] * 100) if stats['unique_transactions'] > 0 else 0
        print(f"      {method:<15}: {count:>5} ({percentage:>5.1f}%)")
    
    return list(payments.values()), stats

# ===== NEW STEP: CREATE CUSTOMER-CENTRIC RECONCILIATION =====
def create_customer_reconciliation(payments: List[Dict], lookup: Dict):
    """
    Create reconciliation records for ALL customers
    """
    print("\n STEP 3: Creating customer-centric reconciliation...")
    
    # Group payments by customer
    customer_payments = {}
    for payment in payments:
        crn = payment['customer_id']
        if crn:
            if crn not in customer_payments:
                customer_payments[crn] = []
            customer_payments[crn].append(payment)
    
    # Create reconciliation records for ALL customers
    reconciliation_records = []
    
    for crn, customer_info in lookup['crn_info'].items():
        customer_txns = customer_payments.get(crn, [])
        
        # Calculate aggregates
        total_payments = len(customer_txns)
        successful_payments = sum(1 for p in customer_txns if p['frontend_status'] == 'success')
        failed_payments = sum(1 for p in customer_txns if p['frontend_status'] == 'failed')
        total_amount = sum(float(p['amount'] or 0) for p in customer_txns)
        mismatched_payments = sum(1 for p in customer_txns if p['has_mismatch'])
        
        # Determine how this customer was identified in payment records
        identification_methods = []
        identification_sources = set()
        
        if customer_txns:
            # Collect all match methods and sources for this customer's transactions
            for txn in customer_txns:
                if txn.get('customer_match_method'):
                    method_info = {
                        'transaction_id': txn['transaction_id'],
                        'match_method': txn['customer_match_method'],
                        'match_details': txn['customer_match_details'],
                        'source_collections': txn.get('source_collections', [])
                    }
                    identification_methods.append(method_info)
                    
                    # Collect all source collections
                    for source in txn.get('source_collections', []):
                        identification_sources.add(source)
            
            # Create summary of identification
            method_counts = {}
            for method_info in identification_methods:
                method = method_info['match_method']
                method_counts[method] = method_counts.get(method, 0) + 1
            
            # Primary identification method (most common)
            primary_method = max(method_counts.items(), key=lambda x: x[1])[0] if method_counts else None
        else:
            primary_method = None
            method_counts = {}
        
        record = {
            'customer_id': crn,
            'customer_name': customer_info['name'],
            'email': customer_info['email'],
            'phone': customer_info['phone'],
            'subscription_status': customer_info['subscription_status'],
            'plan': customer_info['plan'],
            
            # Customer Identification Info
            'customer_identification': {
                'primary_method': primary_method,  # Most common match method
                'all_methods_used': list(method_counts.keys()),  # All methods used
                'method_frequency': method_counts,  # How many times each method was used
                'source_collections': sorted(list(identification_sources)),  # Collections where customer was found
                'detailed_matches': identification_methods  # Full details per transaction
            },
            
            # Payment summary
            'total_payments': total_payments,
            'successful_payments': successful_payments,
            'failed_payments': failed_payments,
            'total_amount_paid': total_amount,
            'mismatched_payments': mismatched_payments,
            
            # All transactions
            'transactions': [p['transaction_id'] for p in customer_txns],
            
            # Flags
            'has_payments': total_payments > 0,
            'has_mismatches': mismatched_payments > 0,
            
            # Metadata
            'reconciled_at': datetime.utcnow()
        }
        
        reconciliation_records.append(record)
    
    print(f"    ✓ Created {len(reconciliation_records)} customer reconciliation records")
    print(f"      - {len(lookup['crn_info'])} known customers")
    
    return reconciliation_records

# ===== NEW STEP: CREATE UNIDENTIFIED PAYMENTS COLLECTION =====
def create_unidentified_records(payments: List[Dict]):
    """
    Create records for payments that could NOT be matched to any customer
    """
    print("\n STEP 3b: Identifying unidentified payments...")
    
    unidentified_records = []
    
    for payment in payments:
        if not payment['customer_id']:  # No customer match found
            
            # Determine what identifiers were available but didn't match
            available_ids = payment['customer_match_details'].get('available_identifiers', {})
            has_any_customer_identifier = (
                available_ids.get('email') or 
                available_ids.get('phone') or 
                available_ids.get('crn') or 
                available_ids.get('auth_id')
            )
            if not has_any_customer_identifier:
                reason = 'no cust identifier found in payment record'
                priority = 'CRITICAL'
            else:
                reason = 'Customer identifier found but not in customer database'
                priority = 'High'
            record = {
                'transaction_id': payment['transaction_id'],
                'status': 'UNIDENTIFIED',
                'reason': 'No matching customer found for available identifiers',
                
                # Available identifiers that didn't match
                'available_identifiers': {
                    'email': available_ids.get('email'),
                    'phone': available_ids.get('phone'),
                    'crn': available_ids.get('crn'),
                    'auth_id': available_ids.get('auth_id'),
                    'txn_id': available_ids.get('txn_id')
                },
                
                # Payment details
                'amount': float(payment['amount'] or 0),
                'currency': payment['currency'],
                'frontend_status': payment.get('frontend_status'),
                'backend_status': payment.get('backend_status'),
                'payment_date': payment.get('frontend_date') or payment.get('intent_date'),
                
                # Source information
                'source_collections': payment.get('source_collections', []),
                'all_identifiers_found': payment.get('all_identifiers_found', []),
                
                # Mismatch information
                'has_mismatch': payment.get('has_mismatch', False),
                'mismatch_severity': payment.get('mismatch_severity'),
                
                # Raw data for investigation
                'raw_documents': payment.get('raw_documents', {}),
                
                # Why each identifier didn't match
                'resolution_attempts': {
                    'email_match': 'Email not found in customer database' if available_ids.get('email') else 'No email available',
                    'phone_match': 'Phone not found in customer database' if available_ids.get('phone') else 'No phone available',
                    'auth_match': 'Auth ID not found in customer database' if available_ids.get('auth_id') else 'No auth ID available',
                    'crn_match': 'CRN not found in customer database' if available_ids.get('crn') else 'No CRN available'
                },
                
                # Action required
                'action_required': 'INVESTIGATE - Manual customer matching needed',
                'priority': 'HIGH' if payment.get('frontend_status') == 'success' else 'MEDIUM',
                
                # Metadata
                'identified_at': datetime.utcnow()
            }
            
            unidentified_records.append(record)
    
    print(f"      Found {len(unidentified_records)} unidentified payments")
    if unidentified_records:
        print(f"     Breakdown by source collection:")
        source_counts = {}
        for record in unidentified_records:
            for source in record['source_collections']:
                source_counts[source] = source_counts.get(source, 0) + 1
        for source, count in sorted(source_counts.items()):
            print(f"       - {source}: {count} unidentified")
    
    return unidentified_records

# ===== STEP: DETECT MISMATCHES =====
def detect_mismatches(payments: List[Dict]) -> int:
    """
    Detect payment mismatches
    """
    print("\n STEP 4: Detecting mismatches...")
    
    mismatch_count = 0
    
    for payment in payments:
        frontend = payment['frontend_status']
        backend = payment['backend_status']
        
        if frontend == 'failed' and backend == 'success':
            payment['has_mismatch'] = True
            payment['mismatch_type'] = 'CRITICAL: Frontend failed but Backend succeeded'
            payment['mismatch_severity'] = 'HIGH'
            payment['action_required'] = 'REFUND CUSTOMER or GRANT SUBSCRIPTION'
            mismatch_count += 1
        
        elif frontend == 'success' and backend in ['failed', 'failure']:
            payment['has_mismatch'] = True
            payment['mismatch_type'] = 'WARNING: Frontend succeeded but Backend failed'
            payment['mismatch_severity'] = 'MEDIUM'
            payment['action_required'] = 'VERIFY PAYMENT SETTLEMENT'
            mismatch_count += 1
        
        elif frontend == 'success' and not backend:
            payment['has_mismatch'] = True
            payment['mismatch_type'] = 'INFO: Frontend success but no backend confirmation'
            payment['mismatch_severity'] = 'LOW'
            payment['action_required'] = 'MONITOR'
            mismatch_count += 1
        
        payment['reconciled_at'] = datetime.utcnow()
        
        try:
            payment['amount'] = float(payment['amount']) if payment['amount'] else 0.0
        except (ValueError, TypeError):
            payment['amount'] = 0.0
    
    print(f"      Found {mismatch_count} mismatches")
    
    critical = sum(1 for p in payments if p.get('mismatch_severity') == 'HIGH')
    medium = sum(1 for p in payments if p.get('mismatch_severity') == 'MEDIUM')
    low = sum(1 for p in payments if p.get('mismatch_severity') == 'LOW')
    
    print(f"        Critical (HIGH): {critical}")
    print(f"        Warning (MEDIUM): {medium}")
    print(f"        Info (LOW): {low}")
    
    return mismatch_count

# ===== SAVE TO MONGODB =====
def save_to_mongodb(customer_records: List[Dict], payment_transactions: List[Dict], unidentified_records: List[Dict]):
    """
    Save to THREE collections:
    1. payment_reconciliation - Customer-centric view
    2. payment_mismatches - Transaction-level mismatches
    3. unidentified_payments - Payments with no customer match
    """
    print(f"\n STEP 5: Saving to MongoDB...")
    
    # ===== 1. Save customer reconciliation =====
    recon_coll = db[RECONCILIATION_COLLECTION]
    
    # Drop old collection completely to remove old indexes
    if RECONCILIATION_COLLECTION in db.list_collection_names():
        db.drop_collection(RECONCILIATION_COLLECTION)
        print(f"      Dropped old {RECONCILIATION_COLLECTION} collection")
    
    # Recreate collection with new indexes
    recon_coll = db[RECONCILIATION_COLLECTION]
    recon_coll.create_index('customer_id', unique=True)
    recon_coll.create_index('has_payments')
    recon_coll.create_index('has_mismatches')
    recon_coll.create_index('customer_identification.primary_method')
    
    if customer_records:
        recon_coll.insert_many(customer_records)
        print(f"     Saved {len(customer_records)} records to {RECONCILIATION_COLLECTION}")
    
    # ===== 2. Save mismatches to separate collection =====
    mismatch_coll = db[MISMATCHES_COLLECTION]
    
    # Drop old collection completely
    if MISMATCHES_COLLECTION in db.list_collection_names():
        db.drop_collection(MISMATCHES_COLLECTION)
        print(f"      Dropped old {MISMATCHES_COLLECTION} collection")
    
    mismatches = [p for p in payment_transactions if p['has_mismatch']]
    
    if mismatches:
        mismatch_coll = db[MISMATCHES_COLLECTION]
        mismatch_coll.create_index('transaction_id', unique=True)
        mismatch_coll.create_index('customer_id')
        mismatch_coll.create_index('mismatch_severity')
        mismatch_coll.create_index([('frontend_status', 1), ('backend_status', 1)])
        
        mismatch_coll.insert_many(mismatches)
        print(f"     Saved {len(mismatches)} mismatches to {MISMATCHES_COLLECTION}")
    else:
        print(f"      No mismatches to save")
    
    # ===== 3. Save unidentified payments (NEW!) =====
    unidentified_coll = db[UNIDENTIFIED_COLLECTION]
    
    # Drop old collection completely
    if UNIDENTIFIED_COLLECTION in db.list_collection_names():
        db.drop_collection(UNIDENTIFIED_COLLECTION)
        print(f"      Dropped old {UNIDENTIFIED_COLLECTION} collection")
    
    if unidentified_records:
        unidentified_coll = db[UNIDENTIFIED_COLLECTION]
        unidentified_coll.create_index('transaction_id', unique=True)
        unidentified_coll.create_index('status')
        unidentified_coll.create_index('priority')
        unidentified_coll.create_index('source_collections')
        unidentified_coll.create_index('frontend_status')
        
        unidentified_coll.insert_many(unidentified_records)
        print(f"     Saved {len(unidentified_records)} unidentified payments to {UNIDENTIFIED_COLLECTION}")
    else:
        print(f"     No unidentified payments (all transactions matched to customers!)")

# ===== GENERATE SUMMARY =====
def generate_summary(customer_records: List[Dict], payments: List[Dict], unidentified_records: List[Dict]):
    """
    Print comprehensive summary report
    """
    print("\n" + "="*80)
    print("RECONCILIATION SUMMARY")
    print("="*80)
    
    total_customers = len(customer_records)
    customers_with_payments = len([r for r in customer_records if r['has_payments']])
    customers_with_mismatches = len([r for r in customer_records if r['has_mismatches']])
    
    print(f"\n Customer Statistics:")
    print(f"   Total Customers: {total_customers:,}")
    print(f"   Customers with Payments: {customers_with_payments:,}")
    print(f"   Customers with Mismatches: {customers_with_mismatches:,}")
    print(f"   Customers with NO Payments: {total_customers - customers_with_payments:,}")
    
    print(f"\n Payment Statistics:")
    total_txns = len(payments)
    identified_txns = len([p for p in payments if p['customer_id']])
    mismatches = sum(1 for p in payments if p['has_mismatch'])
    
    print(f"   Total Transactions: {total_txns:,}")
    print(f"   Identified Transactions: {identified_txns:,}")
    print(f"   Unidentified Transactions: {len(unidentified_records):,}")
    print(f"   Transactions with Mismatches: {mismatches:,}")
    
    # Identification method breakdown
    if customers_with_payments > 0:
        print(f"\n Customer Identification Methods:")
        method_counts = {}
        for record in customer_records:
            if record['has_payments']:
                method = record['customer_identification']['primary_method']
                method_counts[method] = method_counts.get(method, 0) + 1
        
        for method, count in sorted(method_counts.items(), key=lambda x: -x[1]):
            percentage = (count / customers_with_payments * 100)
            print(f"   {method or 'None':<20}: {count:>5} ({percentage:>5.1f}%)")
    
    # Unidentified payments details
    if unidentified_records:
        print(f"\n  UNIDENTIFIED PAYMENTS ALERT:")
        print(f"   {len(unidentified_records)} payment(s) could not be matched to customers")
        print(f"   These require manual investigation!")
        
        high_priority = [u for u in unidentified_records if u['priority'] == 'HIGH']
        if high_priority:
            print(f"\n    HIGH PRIORITY (Successful payments):")
            for i, u in enumerate(high_priority[:3], 1):
                print(f"      {i}. TXN: {u['transaction_id']}")
                print(f"         Amount: ₹{u['amount']}")
                print(f"         Email: {u['available_identifiers'].get('email', 'N/A')}")
                print(f"         Phone: {u['available_identifiers'].get('phone', 'N/A')}")
                print(f"         Sources: {', '.join(u['source_collections'])}")
            
            if len(high_priority) > 3:
                print(f"      ... and {len(high_priority) - 3} more high priority")
    
    # Critical mismatches
    critical = [p for p in payments if p.get('mismatch_severity') == 'HIGH']
    if critical:
        print(f"\n CRITICAL MISMATCHES:")
        for i, p in enumerate(critical[:5], 1):
            print(f"   {i}. TXN: {p['transaction_id']}")
            print(f"      Customer: {p.get('customer_id', 'UNRESOLVED')}")
            print(f"      Amount: ₹{p['amount']}")
            print(f"      Issue: {p['mismatch_type']}")
        
        if len(critical) > 5:
            print(f"   ... and {len(critical) - 5} more")
    
    print("\n" + "="*80)

# ===== MAIN =====
def main():
    try:
        # Step 1: Build lookup
        lookup = build_customer_lookup()
        
        # Step 2: Process payments
        payments, stats = process_payments(lookup)
        
        # Step 3: Detect mismatches
        detect_mismatches(payments)
        
        # Step 4: Create customer reconciliation
        customer_records = create_customer_reconciliation(payments, lookup)
        
        # Step 5: Create unidentified payments collection
        unidentified_records = create_unidentified_records(payments)
        
        # Step 6: Save to MongoDB
        save_to_mongodb(customer_records, payments, unidentified_records)
        
        # Step 7: Generate summary
        generate_summary(customer_records, payments, unidentified_records)
        
        print("\n RECONCILIATION COMPLETE!")
        print(f"\n Collections created:")
        print(f"   ✓ {RECONCILIATION_COLLECTION} ({len(customer_records)} records)")
        print(f"   ✓ {MISMATCHES_COLLECTION} ({len([p for p in payments if p['has_mismatch']])} records)")
        print(f"   ✓ {UNIDENTIFIED_COLLECTION} ({len(unidentified_records)} records)")
        
        if unidentified_records:
            print(f"\n  ACTION REQUIRED:")
            print(f"   - Review {UNIDENTIFIED_COLLECTION} collection")
            print(f"   - Manually match {len(unidentified_records)} unidentified payment(s) to customers")
        
    except Exception as e:
        print(f"\n Error: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        client.close()

if __name__ == "__main__":
    main()