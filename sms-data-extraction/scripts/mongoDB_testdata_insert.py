"""
MongoDB Test Data Insert Script
================================
This script inserts comprehensive test data to test:
1. High severity mismatches (frontend failed + backend success)
2. Unidentified payments (no customer identifiers)
3. Email-based identification
4. Phone-based identification
5. Payment modes (CC and online)
"""

from pymongo import MongoClient
from datetime import datetime
import os
from dotenv import load_dotenv

load_dotenv()

client = MongoClient(os.getenv('MONGO_URI'))
db = client[os.getenv('MONGO_DB_NAME')]

print("="*80)
print("INSERTING COMPREHENSIVE TEST DATA (SAFE UPSERT MODE)")
print("="*80)
print("This script is safe to run multiple times - it will update existing records")
print("="*80)

# Helper function to generate unique log_id
def generate_log_id(txn_id):
    """Generate a unique log_id for payu_logs"""
    return f"LOG_{txn_id}_{int(datetime.utcnow().timestamp())}"

# Safe insert helper
def safe_insert(collection, doc, unique_key='name'):
    """Insert or update document based on unique key"""
    try:
        collection.update_one(
            {unique_key: doc[unique_key]},
            {'$set': doc},
            upsert=True
        )
        return True
    except Exception as e:
        print(f"     Error inserting {doc.get('name', 'unknown')}: {e}")
        return False

# ============================================================================
# TEST CASE 1: HIGH SEVERITY MISMATCH - Frontend Failed, Backend Success
# ============================================================================
print("\n[1] High Severity Mismatch - Frontend Failed + Backend Success")
print("   This is CRITICAL - customer paid but frontend shows failure")

# Payment Intent
safe_insert(db.payment_intent, {
    "name": "TXN_CRITICAL_001",
    "transaction_id": "TXN_CRITICAL_001",
    "txnid": "TXN_CRITICAL_001",
    "amount": 999,
    "email": "critical.user@example.com",
    "phone": "9876543210",
    "productinfo": "Annual Premium Plan",
    "mode": "CC",
    "udf1": "campaign_summer2024",
    "udf2": "discount_50",
    "creation": datetime(2026, 1, 18, 10, 0, 0),
    "extracted_at": datetime.utcnow()
})

# Frontend FAILURE
safe_insert(db.payment_failure, {
    "name": "TXN_CRITICAL_001",
    "transaction_id": "TXN_CRITICAL_001",
    "txnid": "TXN_CRITICAL_001",
    "amount": 999,
    "email": "critical.user@example.com",
    "phone": "9876543210",
    "error_message": "Payment timeout",
    "status": "failed",
    "mode": "CC",
    "udf1": "campaign_summer2024",
    "udf2": "discount_50",
    "creation": datetime(2026, 1, 18, 10, 5, 0),
    "extracted_at": datetime.utcnow()
})

# Backend SUCCESS
safe_insert(db.payu_logs, {
    "name": "TXN_CRITICAL_001",
    "log_id": generate_log_id("TXN_CRITICAL_001"),
    "transaction_id": "TXN_CRITICAL_001",
    "txnid": "TXN_CRITICAL_001",
    "amount": 999,
    "status": "success",
    "mode": "CC",
    "udf1": "campaign_summer2024",
    "udf2": "discount_50",
    "creation": datetime(2026, 1, 18, 10, 10, 0),
    "extracted_at": datetime.utcnow()
})

print("    Upserted TXN_CRITICAL_001")

# ============================================================================
# TEST CASE 2: EMAIL-BASED IDENTIFICATION
# ============================================================================
print("\n[2] Email-Based Identification - Online Payment")

safe_insert(db.payment_success, {
    "name": "TXN_EMAIL_MATCH_001",
    "transaction_id": "TXN_EMAIL_MATCH_001",
    "txnid": "TXN_EMAIL_MATCH_001",
    "amount": 499,
    "email": "subscriber249@example.com",
    "phone": "7777777777",
    "status": "success",
    "mode": "NB",
    "pg_type": "netbanking",
    "udf1": "web_checkout",
    "udf2": "monthly_plan",
    "udf3": "auto_renew_enabled",
    "creation": datetime(2026, 1, 19, 14, 30, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payu_logs, {
    "name": "TXN_EMAIL_MATCH_001",
    "log_id": generate_log_id("TXN_EMAIL_MATCH_001"),
    "transaction_id": "TXN_EMAIL_MATCH_001",
    "txnid": "TXN_EMAIL_MATCH_001",
    "amount": 499,
    "status": "success",
    "mode": "NB",
    "creation": datetime(2026, 1, 19, 14, 35, 0),
    "extracted_at": datetime.utcnow()
})

print("    Upserted TXN_EMAIL_MATCH_001")

# ============================================================================
# TEST CASE 3: PHONE-BASED IDENTIFICATION
# ============================================================================
print("\n[3] Phone-Based Identification - Credit Card Payment")

safe_insert(db.payment_success, {
    "name": "TXN_PHONE_MATCH_001",
    "transaction_id": "TXN_PHONE_MATCH_001",
    "txnid": "TXN_PHONE_MATCH_001",
    "amount": 799,
    "email": "different.email@newdomain.com",
    "phone": "9990000010",
    "status": "success",
    "mode": "CC",
    "pg_type": "card",
    "udf1": "mobile_app",
    "udf2": "yearly_plan",
    "udf3": "referral_code_FRIEND123",
    "udf4": "first_purchase",
    "creation": datetime(2026, 1, 19, 16, 0, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payu_logs, {
    "name": "TXN_PHONE_MATCH_001",
    "log_id": generate_log_id("TXN_PHONE_MATCH_001"),
    "transaction_id": "TXN_PHONE_MATCH_001",
    "txnid": "TXN_PHONE_MATCH_001",
    "amount": 799,
    "status": "success",
    "mode": "CC",
    "creation": datetime(2026, 1, 19, 16, 5, 0),
    "extracted_at": datetime.utcnow()
})

print("    Upserted TXN_PHONE_MATCH_001")

# ============================================================================
# TEST CASE 4: UNIDENTIFIED PAYMENT - No Customer Identifiers
# ============================================================================
print("\n[4] Unidentified Payment - No Customer Info")

safe_insert(db.payment_success, {
    "name": "TXN_UNIDENTIFIED_NO_INFO_001",
    "transaction_id": "TXN_UNIDENTIFIED_NO_INFO_001",
    "txnid": "TXN_UNIDENTIFIED_NO_INFO_001",
    "amount": 1299,
    "status": "success",
    "mode": "DC",
    "pg_type": "card",
    "productinfo": "Premium Annual Subscription",
    "udf1": "guest_checkout",
    "udf2": "no_account",
    "creation": datetime(2026, 1, 19, 18, 0, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payu_logs, {
    "name": "TXN_UNIDENTIFIED_NO_INFO_001",
    "log_id": generate_log_id("TXN_UNIDENTIFIED_NO_INFO_001"),
    "transaction_id": "TXN_UNIDENTIFIED_NO_INFO_001",
    "txnid": "TXN_UNIDENTIFIED_NO_INFO_001",
    "amount": 1299,
    "status": "success",
    "mode": "DC",
    "creation": datetime(2026, 1, 19, 18, 5, 0),
    "extracted_at": datetime.utcnow()
})

print("    Upserted TXN_UNIDENTIFIED_NO_INFO_001")

# ============================================================================
# TEST CASE 5: UNIDENTIFIED - Has Info But Not in Customer Database
# ============================================================================
print("\n[5] Unidentified Payment - Has Info But No Match")

safe_insert(db.payment_success, {
    "name": "TXN_UNIDENTIFIED_NO_MATCH_001",
    "transaction_id": "TXN_UNIDENTIFIED_NO_MATCH_001",
    "txnid": "TXN_UNIDENTIFIED_NO_MATCH_001",
    "amount": 599,
    "email": "unknown.customer@randomdomain.com",
    "phone": "8888888888",
    "status": "success",
    "mode": "UPI",
    "pg_type": "upi",
    "udf1": "upi_app",
    "udf2": "first_time_user",
    "udf3": "no_previous_history",
    "creation": datetime(2026, 1, 19, 20, 0, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payu_logs, {
    "name": "TXN_UNIDENTIFIED_NO_MATCH_001",
    "log_id": generate_log_id("TXN_UNIDENTIFIED_NO_MATCH_001"),
    "transaction_id": "TXN_UNIDENTIFIED_NO_MATCH_001",
    "txnid": "TXN_UNIDENTIFIED_NO_MATCH_001",
    "amount": 599,
    "status": "success",
    "mode": "UPI",
    "creation": datetime(2026, 1, 19, 20, 5, 0),
    "extracted_at": datetime.utcnow()
})

print("    Upserted TXN_UNIDENTIFIED_NO_MATCH_001")

# ============================================================================
# TEST CASE 6: ANOTHER HIGH SEVERITY MISMATCH
# ============================================================================
print("\n[6] High Severity Mismatch - With Email Match")

safe_insert(db.payment_failure, {
    "name": "TXN_CRITICAL_EMAIL_002",
    "transaction_id": "TXN_CRITICAL_EMAIL_002",
    "txnid": "TXN_CRITICAL_EMAIL_002",
    "amount": 899,
    "email": "subscriber100@example.com",
    "phone": "9990000100",
    "status": "failed",
    "error_message": "Card declined",
    "mode": "CC",
    "udf1": "retry_payment",
    "udf2": "card_issue",
    "creation": datetime(2026, 1, 20, 9, 0, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payu_logs, {
    "name": "TXN_CRITICAL_EMAIL_002",
    "log_id": generate_log_id("TXN_CRITICAL_EMAIL_002"),
    "transaction_id": "TXN_CRITICAL_EMAIL_002",
    "txnid": "TXN_CRITICAL_EMAIL_002",
    "amount": 899,
    "status": "success",
    "mode": "CC",
    "creation": datetime(2026, 1, 20, 9, 10, 0),
    "extracted_at": datetime.utcnow()
})

print("    Upserted TXN_CRITICAL_EMAIL_002")

# ============================================================================
# TEST CASE 7: MEDIUM SEVERITY MISMATCH
# ============================================================================
print("\n[7] Medium Severity Mismatch - Frontend Success + Backend Failed")

safe_insert(db.payment_success, {
    "name": "TXN_MEDIUM_MISMATCH_001",
    "transaction_id": "TXN_MEDIUM_MISMATCH_001",
    "txnid": "TXN_MEDIUM_MISMATCH_001",
    "amount": 699,
    "email": "subscriber50@example.com",
    "phone": "9990000050",
    "status": "success",
    "mode": "NB",
    "udf1": "online_banking",
    "udf2": "hdfc_bank",
    "creation": datetime(2026, 1, 20, 11, 0, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payu_logs, {
    "name": "TXN_MEDIUM_MISMATCH_001",
    "log_id": generate_log_id("TXN_MEDIUM_MISMATCH_001"),
    "transaction_id": "TXN_MEDIUM_MISMATCH_001",
    "txnid": "TXN_MEDIUM_MISMATCH_001",
    "amount": 699,
    "status": "failed",
    "error_message": "Settlement failed",
    "mode": "NB",
    "creation": datetime(2026, 1, 20, 11, 10, 0),
    "extracted_at": datetime.utcnow()
})

print("    Upserted TXN_MEDIUM_MISMATCH_001")

# ============================================================================
# TEST CASE 8: Multiple Payments
# ============================================================================
print("\n[8] Multiple Payments from Same Customer")

customer_email = "subscriber150@example.com"

safe_insert(db.payment_success, {
    "name": "TXN_MULTI_CC_001",
    "transaction_id": "TXN_MULTI_CC_001",
    "txnid": "TXN_MULTI_CC_001",
    "amount": 299,
    "email": customer_email,
    "status": "success",
    "mode": "CC",
    "pg_type": "card",
    "udf1": "monthly_subscription",
    "creation": datetime(2026, 1, 15, 10, 0, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payu_logs, {
    "name": "TXN_MULTI_CC_001",
    "log_id": generate_log_id("TXN_MULTI_CC_001"),
    "transaction_id": "TXN_MULTI_CC_001",
    "amount": 299,
    "status": "success",
    "mode": "CC",
    "creation": datetime(2026, 1, 15, 10, 5, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payment_success, {
    "name": "TXN_MULTI_UPI_002",
    "transaction_id": "TXN_MULTI_UPI_002",
    "txnid": "TXN_MULTI_UPI_002",
    "amount": 299,
    "email": customer_email,
    "status": "success",
    "mode": "UPI",
    "pg_type": "upi",
    "udf1": "monthly_subscription",
    "creation": datetime(2026, 1, 16, 10, 0, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payu_logs, {
    "name": "TXN_MULTI_UPI_002",
    "log_id": generate_log_id("TXN_MULTI_UPI_002"),
    "transaction_id": "TXN_MULTI_UPI_002",
    "amount": 299,
    "status": "success",
    "mode": "UPI",
    "creation": datetime(2026, 1, 16, 10, 5, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payment_success, {
    "name": "TXN_MULTI_NB_003",
    "transaction_id": "TXN_MULTI_NB_003",
    "txnid": "TXN_MULTI_NB_003",
    "amount": 299,
    "email": customer_email,
    "status": "success",
    "mode": "NB",
    "pg_type": "netbanking",
    "udf1": "monthly_subscription",
    "creation": datetime(2026, 1, 17, 10, 0, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payu_logs, {
    "name": "TXN_MULTI_NB_003",
    "log_id": generate_log_id("TXN_MULTI_NB_003"),
    "transaction_id": "TXN_MULTI_NB_003",
    "amount": 299,
    "status": "success",
    "mode": "NB",
    "creation": datetime(2026, 1, 17, 10, 5, 0),
    "extracted_at": datetime.utcnow()
})

print("    Upserted 3 payments for CRN-24-00000150")

# ============================================================================
# TEST CASE 9: Phone Normalization
# ============================================================================
print("\n[9] Phone Match with Different Phone Format")

safe_insert(db.payment_success, {
    "name": "TXN_PHONE_NORMALIZED_001",
    "transaction_id": "TXN_PHONE_NORMALIZED_001",
    "txnid": "TXN_PHONE_NORMALIZED_001",
    "amount": 399,
    "phone": "+91 999 000 0020",
    "email": "random_email@test.com",
    "status": "success",
    "mode": "DC",
    "pg_type": "card",
    "udf1": "mobile_payment",
    "creation": datetime(2026, 1, 20, 13, 0, 0),
    "extracted_at": datetime.utcnow()
})

safe_insert(db.payu_logs, {
    "name": "TXN_PHONE_NORMALIZED_001",
    "log_id": generate_log_id("TXN_PHONE_NORMALIZED_001"),
    "transaction_id": "TXN_PHONE_NORMALIZED_001",
    "amount": 399,
    "status": "success",
    "mode": "DC",
    "creation": datetime(2026, 1, 20, 13, 5, 0),
    "extracted_at": datetime.utcnow()
})

print("    Upserted TXN_PHONE_NORMALIZED_001")

# ============================================================================
# TEST CASE 10: LOW SEVERITY MISMATCH
# ============================================================================
print("\n[10] Low Severity Mismatch - No Backend Confirmation")

safe_insert(db.payment_success, {
    "name": "TXN_LOW_MISMATCH_001",
    "transaction_id": "TXN_LOW_MISMATCH_001",
    "txnid": "TXN_LOW_MISMATCH_001",
    "amount": 199,
    "email": "subscriber75@example.com",
    "status": "success",
    "mode": "WALLET",
    "pg_type": "wallet",
    "udf1": "paytm_wallet",
    "creation": datetime(2026, 1, 20, 15, 0, 0),
    "extracted_at": datetime.utcnow()
})

print("    Upserted TXN_LOW_MISMATCH_001")

# ============================================================================
# SUMMARY
# ============================================================================
print("\n" + "="*80)
print(" TEST DATA UPSERT COMPLETE")
print("="*80)

print("\n What was inserted/updated:")
print("\n HIGH SEVERITY MISMATCHES:")
print("   • TXN_CRITICAL_001 - Frontend failed + Backend success")
print("   • TXN_CRITICAL_EMAIL_002 - Email match, payment mismatch")

print("\n  MEDIUM SEVERITY:")
print("   • TXN_MEDIUM_MISMATCH_001 - Frontend success + Backend failed")

print("\nℹ  LOW SEVERITY:")
print("   • TXN_LOW_MISMATCH_001 - No backend confirmation")

print("\n UNIDENTIFIED:")
print("   • TXN_UNIDENTIFIED_NO_INFO_001 - No customer identifiers")
print("   • TXN_UNIDENTIFIED_NO_MATCH_001 - Has info but no match")

print("\n IDENTIFIED:")
print("   • TXN_EMAIL_MATCH_001 → CRN-24-00000249 (email)")
print("   • TXN_PHONE_MATCH_001 → CRN-24-00000010 (phone)")
print("   • TXN_PHONE_NORMALIZED_001 → CRN-24-00000020 (phone)")
print("   • TXN_MULTI_* (3) → CRN-24-00000150 (email)")

print("\n PAYMENT MODES:")
print("   CC: 5 | NB: 3 | DC: 2 | UPI: 2 | WALLET: 1")

print("\n NEXT STEPS:")
print("1. python payment_reconciliation.py")
print("2. python mongodb_to_clickhouse_sync.py")
print("3. Query ClickHouse for analysis")

print("\n Your existing data is safe!")
print(" This script can be run multiple times safely!")

client.close()