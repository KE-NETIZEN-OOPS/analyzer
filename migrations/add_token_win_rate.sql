-- Add token-by-token win rate column to pnl_results table
-- This metric counts percentage of tokens (not trades) with positive P&L
-- Example: 10 profitable tokens, 10 losing tokens, 5 zero P&L → 10/(10+10) = 50%

ALTER TABLE pnl_results
ADD COLUMN IF NOT EXISTS token_win_rate_percentage NUMERIC DEFAULT 0;

-- Add index for filtering on token win rate (useful for dashboards)
CREATE INDEX IF NOT EXISTS idx_pnl_results_token_win_rate
ON pnl_results(token_win_rate_percentage)
WHERE token_win_rate_percentage > 0;

-- Comment on the column for clarity
COMMENT ON COLUMN pnl_results.token_win_rate_percentage IS
'Percentage of tokens with positive P&L (excludes tokens with zero P&L from denominator)';
