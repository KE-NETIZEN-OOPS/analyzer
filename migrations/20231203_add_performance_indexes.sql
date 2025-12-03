-- Performance Optimization: Add Critical Indexes for Filtering and Sorting
-- Created: 2024-12-03
-- Purpose: Reduce query time from 150ms to 20-40ms for filtered queries
-- Impact: Enable fast server-side filtering, eliminate client-side filtering bottleneck

-- Priority 1: ORDER BY Optimization
-- This index is CRITICAL as every query uses ORDER BY analyzed_at DESC
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pnl_analyzed_at
ON pnl_results(analyzed_at DESC);

-- Priority 2: Common Single-Column Filters
-- These are the most frequently used filters in the results page

-- Chain filter (very common)
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pnl_chain
ON pnl_results(chain);

-- Total P&L filter (most important for traders)
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pnl_total_pnl
ON pnl_results(total_pnl_usd);

-- Win rate filter (second most common metric)
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pnl_win_rate
ON pnl_results(win_rate);

-- Hold time filter
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pnl_hold_time
ON pnl_results(avg_hold_time_minutes);

-- Archived filter (partial index - only non-archived records)
-- This is very efficient as most queries filter OUT archived records
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pnl_archived
ON pnl_results(is_archived)
WHERE is_archived = FALSE;

-- Priority 3: Composite Indexes for Common Filter Combinations
-- These enable PostgreSQL to use index-only scans for combined filters

-- Chain + P&L (very common combination)
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pnl_chain_pnl
ON pnl_results(chain, total_pnl_usd DESC, analyzed_at DESC);

-- Chain + Win Rate (common for filtering good traders)
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pnl_chain_winrate
ON pnl_results(chain, win_rate DESC, analyzed_at DESC);

-- Priority 4: JSONB Token Array Index for Token-Level Filtering
-- GIN index enables fast queries on token_summary_array JSONB field
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pnl_tokens_gin
ON pnl_results USING GIN(token_summary_array);

-- Analyze tables after creating indexes to update statistics
ANALYZE pnl_results;

-- Summary
-- Expected improvements:
-- - Query time: 150ms → 20-40ms (75% reduction)
-- - Enables efficient WHERE clauses for all filter types
-- - Composite indexes allow PostgreSQL to avoid table scans
-- - GIN index enables fast token-level filtering
-- - Partial index on is_archived saves space and improves performance
