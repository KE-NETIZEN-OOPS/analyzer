# P&L Tracker API Integration Guide

**For AI Agents & Pattern Recognition Systems**

This guide explains how to integrate with the P&L Tracker API to build AI agents for identifying copy-tradable wallets through pattern recognition and metric correlation analysis.

---

## Quick Start

### Endpoint
```
GET /api/results
```

### Base URL
```
http://your-server-address:8080/api/results
```

### Parameters
| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `offset` | integer | 0 | Pagination offset |
| `limit` | integer | 50 | Records per page (max: 25,000) |
| `chain` | string | all | Filter by blockchain (e.g., "solana") |

### Example Request
```bash
curl "http://localhost:8080/api/results?limit=100&chain=solana"
```

---

## Response Structure

### Top-Level Schema
```json
{
  "data": {
    "results": [ /* array of wallet analysis results */ ],
    "pagination": {
      "total_count": 150,
      "limit": 50,
      "offset": 0,
      "has_more": true
    },
    "summary": {
      "total_wallets": 150,
      "profitable_wallets": 98,
      "total_pnl_usd": 487234.50,
      "average_pnl_usd": 3248.23,
      "profitability_rate": 65.33
    }
  },
  "timestamp": "2024-11-18T10:45:15Z"
}
```

### Single Wallet Result Object
```json
{
  "wallet_address": "9B5X6Y7Z8K9L0M1N2O3P4Q5R6S7T8U9V0W1X2Y",
  "chain": "solana",

  // Core P&L Metrics
  "total_pnl_usd": 15234.50,
  "realized_pnl_usd": 12500.00,
  "unrealized_pnl_usd": 2734.50,
  "roi_percentage": 152.34,

  // Trading Performance
  "total_trades": 47,
  "win_rate": 72.34,
  "avg_hold_time_minutes": 1440.5,
  "unique_tokens_count": 12,
  "active_days_count": 89,
  "incomplete_trades_count": 0,

  // Copy-Trading Metrics (CRITICAL)
  "expectancy_percentage": 8.45,
  "skill_pnl_ratio": 0.82,
  "median_roi_percentage": 45.67,
  "median_loss_percentage": -15.32,
  "median_profit_usd": 287.50,
  "avg_win_percentage": 67.89,
  "avg_loss_percentage": -22.34,
  "top_1_pnl_usd": 2845.67,

  // Token-Level Data
  "token_results": [
    {
      "token_address": "EPjFWaLb3d...",
      "roi_percentage": 245.67
    }
  ],

  // Metadata
  "analyzed_at": "2024-11-18T10:30:00Z",
  "transactions_fetched": 342,
  "was_transaction_limit_hit": false
}
```

---

## Metrics Reference

### 1. Core P&L Metrics

| Metric | Type | Description | Formula |
|--------|------|-------------|---------|
| `total_pnl_usd` | float | Total profit/loss in USD | realized + unrealized P&L |
| `realized_pnl_usd` | float | Closed position P&L | Sum of completed trades |
| `unrealized_pnl_usd` | float | Open position P&L | Current value - cost basis |
| `roi_percentage` | float | Return on investment | (total_pnl / invested) × 100 |

**AI Use:** Filter profitable traders, rank by absolute returns.

---

### 2. Trading Performance Metrics

| Metric | Type | Range | Description |
|--------|------|-------|-------------|
| `total_trades` | int | 0+ | Number of completed trades |
| `win_rate` | float | 0-100 | Percentage of winning trades |
| `avg_hold_time_minutes` | float | 0+ | Average position duration |
| `unique_tokens_count` | int | 0+ | Number of different tokens traded |
| `active_days_count` | int | 0+ | Days with trading activity |
| `incomplete_trades_count` | int | 0+ | Trades missing buy/sell pairs |

**AI Use:**
- **Win Rate**: Consistency indicator (>60% = strong)
- **Hold Time**: Strategy classification (scalper vs position trader)
- **Unique Tokens**: Diversification measure
- **Active Days**: Activity frequency scorer

---

### 3. Copy-Trading Metrics (CRITICAL FOR AI)

#### 3.1 Skill vs Luck Indicators

**`skill_pnl_ratio`** (float, 0-1)
- **Formula:** `(total_pnl - top_1_pnl) / total_pnl`
- **Interpretation:**
  - `0.0-0.3`: Luck-dependent (avoid)
  - `0.3-0.7`: Mixed skill/luck
  - `0.7-1.0`: Strong skill-based trading (COPY)
- **AI Use:** Primary filter for copy-worthy wallets

**`expectancy_percentage`** (float)
- **Formula:** `(win_rate × avg_win) + ((1 - win_rate) × avg_loss)`
- **Interpretation:**
  - Positive: Mathematically profitable strategy
  - Negative: Losing strategy
- **AI Use:** Statistical edge identification

**`top_1_pnl_usd`** (float)
- Largest single token profit
- **AI Use:** Calculate concentration ratio: `top_1_pnl / total_pnl`
  - >0.5 = risky (one lucky trade)
  - <0.3 = distributed gains (safer)

#### 3.2 Risk Management Indicators

**`median_loss_percentage`** (float, negative)
- Typical loss magnitude when losing
- **Interpretation:**
  - Better than -20%: Controlled risk
  - Worse than -50%: High risk exposure
- **AI Use:** Risk tolerance matching

**`avg_loss_percentage`** (float, negative)
- Average loss across losing trades
- **AI Use:** Downside risk assessment

**`median_roi_percentage`** (float)
- Middle ROI value across all tokens
- **AI Use:** Typical performance metric (less affected by outliers)

#### 3.3 Profit Quality Indicators

**`avg_win_percentage`** (float)
- Average gain on winning trades
- **AI Use:** Upside potential measure

**`median_profit_usd`** (float)
- Median dollar profit per win
- **AI Use:** Trade sizing and capital scale indicator

---

### 4. Token-Level Data

**`token_results`** (array)
```json
[
  {
    "token_address": "EPjFWaLb3d...",
    "roi_percentage": 245.67
  }
]
```

**AI Use:**
- Count tokens above X% ROI threshold
- Calculate ROI distribution (variance, median, percentiles)
- Identify concentration in few tokens vs spread across many
- Pattern: wallets with 5+ tokens above 50% ROI = strong performers

---

## AI Pattern Recognition Guide

### High-Skill Trader Profile (COPY-WORTHY)
```
skill_pnl_ratio > 0.7
AND expectancy_percentage > 0
AND win_rate > 50%
AND median_loss_percentage > -25%
AND unique_tokens_count > 5
```

**Interpretation:** Demonstrates skill, statistical edge, controlled risk, diversification.

---

### Luck-Dependent Profile (AVOID)
```
skill_pnl_ratio < 0.3
OR (top_1_pnl_usd / total_pnl_usd) > 0.6
OR win_rate < 40%
```

**Interpretation:** Success from one lucky trade or inconsistent performance.

---

### Consistent Performer Profile
```
win_rate > 60%
AND active_days_count > 30
AND avg_hold_time_minutes BETWEEN 60 AND 7200
AND incomplete_trades_count < 5
```

**Interpretation:** Regular activity, balanced holding periods, clean trade data.

---

### Risk-Taker Profile
```
median_loss_percentage < -30%
OR avg_loss_percentage < -40%
OR unique_tokens_count < 3
```

**Interpretation:** High-risk approach, concentrated bets, large losses.

---

### Conservative/Safe Profile
```
median_loss_percentage > -15%
AND avg_loss_percentage > -20%
AND unique_tokens_count > 8
AND skill_pnl_ratio > 0.5
```

**Interpretation:** Controlled downside, diversified, skill-based.

---

## Key Metric Correlations

### For AI Pattern Recognition

#### 1. Skill Validation
```python
# Check if gains are distributed (not from one lucky trade)
concentration_ratio = top_1_pnl_usd / total_pnl_usd
if concentration_ratio > 0.5:
    # Likely luck, not skill
    skip_wallet()
```

#### 2. Risk-Reward Balance
```python
# Asymmetric risk-reward (win more than you lose)
if abs(avg_win_percentage) > abs(avg_loss_percentage):
    # Positive risk-reward profile
    good_candidate()
```

#### 3. Statistical Edge
```python
# Kelly Criterion approximation
edge = (win_rate / 100) - ((1 - win_rate / 100) * abs(avg_loss_percentage) / avg_win_percentage)
if edge > 0:
    # Positive expectancy
    has_statistical_edge()
```

#### 4. Profitable Token Distribution
```python
# Count tokens above thresholds
tokens_above_50 = count(token.roi_percentage > 50 for token in token_results)
tokens_above_100 = count(token.roi_percentage > 100 for token in token_results)

if tokens_above_50 >= 3 and tokens_above_100 >= 1:
    # Multiple big winners
    strong_performer()
```

---

## Example Use Cases

### Use Case 1: Find Elite Copy Traders
```python
filters = {
    "skill_pnl_ratio__gte": 0.7,
    "expectancy_percentage__gte": 10,
    "win_rate__gte": 60,
    "median_loss_percentage__gte": -20,
    "unique_tokens_count__gte": 5,
    "total_trades__gte": 20
}
```

### Use Case 2: Identify Scalpers
```python
filters = {
    "avg_hold_time_minutes__lte": 60,
    "total_trades__gte": 50,
    "win_rate__gte": 55,
    "expectancy_percentage__gte": 5
}
```

### Use Case 3: Find Multi-Bagger Hunters
```python
# Filter in application code
for wallet in results:
    tokens_10x = [t for t in wallet.token_results if t.roi_percentage >= 1000]
    if len(tokens_10x) >= 2 and wallet.skill_pnl_ratio > 0.5:
        # Found a skilled 10x+ trader
        candidates.append(wallet)
```

### Use Case 4: Conservative Copy Targets
```python
filters = {
    "median_loss_percentage__gte": -15,
    "skill_pnl_ratio__gte": 0.6,
    "win_rate__gte": 65,
    "unique_tokens_count__gte": 8,
    "expectancy_percentage__gte": 8
}
```

---

## Important Field Relationships

### Timeframe & Data Quality
- `was_transaction_limit_hit = true`: Incomplete data, may bias metrics
- `incomplete_trades_count > 10`: Noisy data, handle carefully
- `transactions_fetched < 50`: Limited data sample

### Portfolio Representation
- `token_address = "portfolio"`: This is a portfolio summary, not individual token
- `token_symbol = "PORTFOLIO"`: Confirms portfolio-level aggregation
- `token_results` array contains individual token breakdowns

---

## Performance Optimization

### Pagination Strategy
```bash
# For AI training on large datasets
limit=25000  # Max allowed, ~1MB response
offset=0

# First batch
GET /api/results?limit=25000&offset=0

# Second batch
GET /api/results?limit=25000&offset=25000
```

### Filtering on Client Side
- API returns all wallets matching basic filters
- Apply complex metric correlations in your AI agent
- Cache results locally to avoid repeated queries

### Response Size
- 25,000 records ≈ 1MB (lightweight summary format)
- `token_results` array is minimal (only address + ROI)
- No heavy portfolio JSON deserialization

---

## Metric Importance Ranking

For AI agent feature engineering, prioritize metrics in this order:

### Tier 1: Critical (Must Use)
1. `skill_pnl_ratio` - Primary skill indicator
2. `expectancy_percentage` - Statistical edge
3. `win_rate` - Consistency measure
4. `total_pnl_usd` - Absolute performance
5. `roi_percentage` - Relative performance

### Tier 2: Important (Strongly Recommended)
6. `median_loss_percentage` - Risk management
7. `avg_win_percentage` / `avg_loss_percentage` - Risk/reward
8. `median_roi_percentage` - Typical performance
9. `total_trades` - Sample size
10. `unique_tokens_count` - Diversification

### Tier 3: Contextual (Useful for Segmentation)
11. `avg_hold_time_minutes` - Strategy type
12. `active_days_count` - Activity frequency
13. `median_profit_usd` - Capital scale
14. `top_1_pnl_usd` - Concentration risk
15. `token_results` - Distribution analysis

### Tier 4: Metadata (Data Quality)
16. `incomplete_trades_count` - Data cleanliness
17. `was_transaction_limit_hit` - Completeness
18. `transactions_fetched` - Sample size

---

## Error Handling

### HTTP Status Codes
- `200 OK` - Success
- `400 Bad Request` - Invalid parameters
- `500 Internal Server Error` - System issue

### Error Response
```json
{
  "error": "Error description",
  "timestamp": "2024-11-18T10:45:15Z"
}
```

---

## Additional Resources

### Formulas & Calculations

**ROI Calculation:**
```
roi_percentage = (total_pnl_usd / total_invested_usd) × 100
```

**Expectancy:**
```
expectancy = (win_rate × avg_win%) + ((100 - win_rate) × avg_loss%)
```

**Skill Ratio:**
```
skill_pnl_ratio = (total_pnl_usd - top_1_pnl_usd) / total_pnl_usd
```

**Concentration Ratio:**
```
concentration = top_1_pnl_usd / total_pnl_usd
```

---

## Summary

This API provides rich, pre-calculated metrics specifically designed for identifying copy-tradable wallets. The most important indicators are:

1. **Skill vs Luck:** `skill_pnl_ratio`, `top_1_pnl_usd` concentration
2. **Statistical Edge:** `expectancy_percentage`
3. **Risk Management:** `median_loss_percentage`, loss metrics
4. **Consistency:** `win_rate`, `active_days_count`
5. **Token Performance:** `token_results` array for distribution analysis

Build your AI agent to combine these metrics, looking for wallets with high skill ratios, positive expectancy, controlled risk, and consistent performance across multiple tokens.

---

**Questions?** Contact the development team or refer to the source code in `api_server/src/handlers.rs` and `api_server/src/types.rs`.
