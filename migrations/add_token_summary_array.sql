-- Add minimal token summary array for dynamic ROI filtering
-- Contains only token_address and roi_percentage for efficient filtering
-- Replaces hardcoded profitable_tokens_above_20pct field

-- Add new JSONB column for token summaries
ALTER TABLE pnl_results ADD COLUMN IF NOT EXISTS token_summary_array JSONB DEFAULT '[]'::jsonb;

-- Remove hardcoded profitable tokens field (no longer needed)
ALTER TABLE pnl_results DROP COLUMN IF EXISTS profitable_tokens_above_20pct;

-- Migration complete
-- Storage impact: ~80 bytes per token, ~20MB for 25k wallets
-- Enables dynamic filtering on ANY threshold percentage
