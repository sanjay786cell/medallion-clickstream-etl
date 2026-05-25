-- DDL Schema Initialization for OLAP Data Warehouse
-- This file defines the gold analytical tables and builds indices for performance.

-- 1. Category Revenue Analytics
CREATE TABLE IF NOT EXISTS gold_revenue_by_category (
    event_date DATE NOT NULL,
    category VARCHAR(50) NOT NULL,
    total_revenue DECIMAL(12, 2) NOT NULL,
    sales_count INTEGER NOT NULL,
    unique_purchasers INTEGER NOT NULL,
    PRIMARY KEY (event_date, category)
);

-- 2. Multi-Stage Conversion Funnel by Device
CREATE TABLE IF NOT EXISTS gold_conversion_funnel (
    event_date DATE NOT NULL,
    device VARCHAR(30) NOT NULL,
    sessions_page_view INTEGER NOT NULL,
    sessions_product_view INTEGER NOT NULL,
    sessions_add_to_cart INTEGER NOT NULL,
    sessions_purchase INTEGER NOT NULL,
    PRIMARY KEY (event_date, device)
);

-- 3. Daily Session Performance Metrics
CREATE TABLE IF NOT EXISTS gold_session_metrics (
    event_date DATE NOT NULL PRIMARY KEY,
    total_sessions INTEGER NOT NULL,
    avg_session_duration_sec DECIMAL(8, 2) NOT NULL,
    avg_actions_per_session DECIMAL(6, 2) NOT NULL,
    bounce_rate_pct DECIMAL(5, 2) NOT NULL
);

-- 4. Geographic Sales Distribution
CREATE TABLE IF NOT EXISTS gold_geo_analytics (
    event_date DATE NOT NULL,
    country VARCHAR(100) NOT NULL,
    region VARCHAR(100) NOT NULL,
    total_revenue DECIMAL(12, 2) NOT NULL,
    sales_count INTEGER NOT NULL,
    unique_users INTEGER NOT NULL,
    PRIMARY KEY (event_date, country, region)
);

-- Create performance indexes for Streamlit dashboard filtering
CREATE INDEX IF NOT EXISTS idx_rev_date ON gold_revenue_by_category (event_date);
CREATE INDEX IF NOT EXISTS idx_funnel_date ON gold_conversion_funnel (event_date);
CREATE INDEX IF NOT EXISTS idx_sessions_date ON gold_session_metrics (event_date);
CREATE INDEX IF NOT EXISTS idx_geo_date ON gold_geo_analytics (event_date);
