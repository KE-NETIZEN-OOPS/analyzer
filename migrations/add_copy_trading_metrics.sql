-- Add copy-trading metrics columns to pnl_results table
-- These metrics enable advanced filtering for copy-trading analysis

-- Add new columns with default values for backward compatibility
ALTER TABLE pnl_results ADD COLUMN IF NOT EXISTS expectancy_percentage NUMERIC DEFAULT 0;
ALTER TABLE pnl_results ADD COLUMN IF NOT EXISTS median_loss_percentage NUMERIC DEFAULT 0;
ALTER TABLE pnl_results ADD COLUMN IF NOT EXISTS skill_pnl_ratio NUMERIC DEFAULT 0;
ALTER TABLE pnl_results ADD COLUMN IF NOT EXISTS profitable_tokens_above_20pct INTEGER DEFAULT 0;
ALTER TABLE pnl_results ADD COLUMN IF NOT EXISTS median_roi_percentage NUMERIC DEFAULT 0;
ALTER TABLE pnl_results ADD COLUMN IF NOT EXISTS avg_win_percentage NUMERIC DEFAULT 0;
ALTER TABLE pnl_results ADD COLUMN IF NOT EXISTS avg_loss_percentage NUMERIC DEFAULT 0;
ALTER TABLE pnl_results ADD COLUMN IF NOT EXISTS median_profit_usd NUMERIC DEFAULT 0;
ALTER TABLE pnl_results ADD COLUMN IF NOT EXISTS top_1_pnl_usd NUMERIC DEFAULT 0;

-- Note: No indexes created since filtering is client-side
-- This avoids slowing down INSERT operations
