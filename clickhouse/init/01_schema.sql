CREATE DATABASE IF NOT EXISTS sms_analytics;
USE sms_analytics;

-- 1. DIMENSION TABLE: Customers
CREATE TABLE IF NOT EXISTS customers_dim
(
    customer_id String,
    customer_name Nullable(String),
    email Nullable(String),
    phone Nullable(String),
    auth_id Nullable(String),
    subscription_status Nullable(String),
    plan Nullable(String),
    
    -- Metadata
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now(),
    extracted_at DateTime
)
ENGINE = ReplacingMergeTree(updated_at)
PRIMARY KEY (customer_id)
ORDER BY (customer_id);

-- 2. FACT TABLE: Customer Payments (Reconciliation)

CREATE TABLE IF NOT EXISTS customer_payments_fact
(
    -- Keys
    customer_id String,
    reconciliation_date Date DEFAULT toDate(now()),
    
    -- Customer Info (denormalized for faster queries)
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
ORDER BY (customer_id, reconciliation_date);

-- 3. FACT TABLE: Payment Events (All Transactions)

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
ORDER BY (transaction_id, event_type, event_timestamp);

-- 4. FACT TABLE: Payment Mismatches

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
ORDER BY (transaction_id, mismatch_severity, mismatch_date);

-- 5. FACT TABLE: Unidentified Payments

CREATE TABLE IF NOT EXISTS unidentified_payments_fact
(
    -- Keys
    transaction_id String,
    identified_date Date DEFAULT toDate(now()),
    
    -- Status
    status String DEFAULT 'UNIDENTIFIED',
    priority Enum8('LOW' = 1, 'MEDIUM' = 2, 'HIGH' = 3),
    reason String,
    
    -- Available Identifiers (that didn't match)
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
ORDER BY (transaction_id, priority, identified_date);

-- INDEXES FOR FASTER QUERIES

-- Customer payments indexes
CREATE INDEX IF NOT EXISTS idx_customer_payments_status 
ON customer_payments_fact (subscription_status) TYPE minmax GRANULARITY 4;

CREATE INDEX IF NOT EXISTS idx_customer_payments_has_mismatches 
ON customer_payments_fact (has_mismatches) TYPE set(2) GRANULARITY 4;

-- Payment events indexes
CREATE INDEX IF NOT EXISTS idx_payment_events_customer 
ON payment_events (customer_id) TYPE bloom_filter GRANULARITY 4;

CREATE INDEX IF NOT EXISTS idx_payment_events_amount 
ON payment_events (amount) TYPE minmax GRANULARITY 4;

-- Mismatches indexes
CREATE INDEX IF NOT EXISTS idx_mismatches_severity 
ON payment_mismatches_fact (mismatch_severity) TYPE set(4) GRANULARITY 4;

-- MATERIALIZED VIEWS FOR COMMON ANALYTICS

-- Daily Payment Summary
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_payment_summary
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, event_type)
AS SELECT
    event_date,
    event_type,
    count() as transaction_count,
    sum(amount) as total_amount,
    uniq(customer_id) as unique_customers
FROM payment_events
GROUP BY event_date, event_type;

-- Customer Payment Summary
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_customer_payment_summary
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(reconciliation_date)
ORDER BY (customer_id)
AS SELECT
    customer_id,
    reconciliation_date,
    sumState(total_amount_paid) as total_spent,
    sumState(total_payments) as total_transactions,
    sumState(successful_payments) as successful_count,
    sumState(failed_payments) as failed_count
FROM customer_payments_fact
GROUP BY customer_id, reconciliation_date;