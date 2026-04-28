CREATE TABLE IF NOT EXISTS campaign_aggregates (
    campaign_id VARCHAR(64) NOT NULL,
    window_start BIGINT NOT NULL,
    bids BIGINT NOT NULL,
    clicks BIGINT NOT NULL,
    wins BIGINT NOT NULL,
    revenue DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (campaign_id, window_start)
);

CREATE INDEX IF NOT EXISTS idx_campaign_aggregates_updated_at
    ON campaign_aggregates (updated_at DESC);
