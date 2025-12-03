-- Phase 2 Optimization: Add index for token_win_rate_percentage
-- Created: 2024-12-03
-- Purpose: Enable fast filtering on token win rate metrics

-- Token win rate index for Phase 2 filters
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pnl_token_win_rate
ON pnl_results(token_win_rate_percentage);

-- Analyze table after creating index to update statistics
ANALYZE pnl_results;

-- Summary:
-- - Enables fast queries on min/max_token_win_rate filters
-- - Uses B-tree index (default) for range queries
-- - CONCURRENTLY flag allows non-blocking index creation
