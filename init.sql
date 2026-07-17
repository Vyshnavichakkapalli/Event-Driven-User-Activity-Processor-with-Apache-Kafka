CREATE TABLE IF NOT EXISTS daily_unique_users (
    report_date DATE PRIMARY KEY,
    unique_users_count INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS daily_event_type_counts (
    report_date DATE,
    event_type VARCHAR(255),
    event_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (report_date, event_type)
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id VARCHAR(255) PRIMARY KEY,
    processed_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS daily_user_seen (
    report_date DATE NOT NULL,
    user_id VARCHAR(255) NOT NULL,
    PRIMARY KEY (report_date, user_id)
);

CREATE INDEX IF NOT EXISTS idx_event_type_counts_date_count
ON daily_event_type_counts (report_date, event_count DESC);
