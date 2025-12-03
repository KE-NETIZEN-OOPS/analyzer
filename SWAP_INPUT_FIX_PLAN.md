# Swap Input Fix Plan - Root Cause Analysis & Solution

## Executive Summary

**Problem**: $34.88 variance in MASHA wallet total_invested ($5,106.67 actual vs $5,071.79 expected)

**Root Cause**: The implicit pricing path in `zerion_client/src/lib.rs` correctly calculates what was spent in multi-hop swaps BUT doesn't populate `swap_input_usd_value`, causing the P&L engine to fall back to BirdEye market prices instead of using actual swap costs.

**Impact**: 3 out of 7 MASHA BUY transactions used BirdEye prices instead of actual Zerion swap costs, resulting in cumulative variance of $31.75 which accounts for the $34.88 total variance.

---

## Deep Analysis

### 1. How the System Works (Ideal Flow)

```
Zerion API → Financial Events → P&L Engine → total_invested calculation
                   ↓
            swap_input_usd_value
                   ↓
        (actual amount spent)
```

**P&L Engine Logic** (`pnl_core/src/new_pnl_engine.rs:896-919`):
```rust
let total_invested_usd: Decimal = buy_events_for_invested.iter().map(|e| {
    if let Some(swap_input_value) = e.swap_input_usd_value {
        // Use actual spent amount (correct for slippage)
        swap_input_value
    } else {
        // Fall back to market value (may differ from actual spend)
        e.usd_value
    }
}).sum();
```

**Cost Basis Calculation** (`pnl_core/src/new_pnl_engine.rs:1183-1191`):
```rust
let buy_cost_per_token = if let Some(swap_input_value) = buy_event.swap_input_usd_value {
    // Multi-hop: actual cost = total spent / quantity
    swap_input_value / buy_event.quantity
} else {
    // Regular: use market price
    buy_event.usd_price_per_token
};
```

### 2. Code Paths in zerion_client

There are **3 different code paths** that create financial events:

#### Path A: Net Transfers with Multi-hop Detection (Lines 1776-1893)
- **When Used**: Trade pairs where net transfers can be calculated
- **Status**: ✅ WORKING - Sets swap_input fields correctly
- **Location**: `zerion_client/src/lib.rs:1865-1893`
- **Code**:
```rust
if *is_positive && !out_side_tokens.is_empty() && total_out_usd_value > 0.0 {
    let swap_input_usd_value = Some(Decimal::from_f64_retain(total_out_usd_value).unwrap_or(Decimal::ZERO));
    // Calls convert_transfer_to_event_with_swap_info which DOES set swap_input
}
```

#### Path B: Implicit Swap Pricing (Lines 2076-2127)
- **When Used**: When Zerion provides stable currency prices, used to calculate implicit price for volatile token
- **Status**: ❌ BROKEN - Does NOT set swap_input fields
- **Location**: `zerion_client/src/lib.rs:2088-2096`
- **Problem**: Calls `convert_transfer_with_implicit_price` which sets:
```rust
// Lines 2255-2257 in convert_transfer_with_implicit_price
swap_input_token: None,
swap_input_quantity: None,
swap_input_usd_value: None,  // ❌ SHOULD BE: Some(stable_side_value_usd)
```

#### Path C: Standard Conversion (No Implicit Pricing)
- **When Used**: Transactions where Zerion provides prices for both sides
- **Status**: ✅ WORKING - No swap_input needed (uses Zerion prices directly)
- **Location**: `zerion_client/src/lib.rs:2116-2118`

### 3. MASHA Wallet Analysis

**Total: 7 BUY transactions**

**4 transactions used Path B (Implicit Pricing)** - These have correct prices but missing swap_input:
1. `5kyg3MqRzJvMVPcyCW6VTACyngYM2v3hnvcqr8rTiPjMXit2rW29FA2Wfow4WAcFNzyqQ2AFdLqXyPcoXx19vaUPnjj`
   - Zerion stable value: $656.02
   - Implicit price calculated correctly
   - ✅ swap_input SHOULD BE: $656.02

2. `2fmEjJtxnmBioYGaYCzLcqaoxWbqzKiSV4UFygRpPz87EcUMmzLgWcwa5fkytEdadCzdCUDyT5t1hCimos92wQ4a`
   - Zerion stable value: $289.49
   - Implicit price calculated correctly
   - ✅ swap_input SHOULD BE: $289.49

3. `5Cb3vjNWDJGPkayDbLFvFcD67aJA3q3u8TqMRmue4hMoxzG1f7SoGL4t1kXPwoKRfMTPYts68sQYNsbw6wkbNSYx`
   - Zerion stable value: $573.40
   - Implicit price calculated correctly
   - ✅ swap_input SHOULD BE: $573.40

4. `rtpiTtneQ9NeasDydyjvLoAoAueKVUjfneocPVvJXit2rW29FA2Wfow4WAcFNzyqQ2AFdLqXyPcoXx19vaUPnjj` (SELL)
   - Zerion stable value: $3262.20
   - This is a SELL event, uses implicit pricing correctly
   - ✅ No swap_input needed for SELL

**3 transactions used BirdEye enrichment** - No Zerion prices, fell back to BirdEye:
- `2dETabf2vq1fL1JEaAPyjbxJiKdxgijo5V7hPBSVd5b7HFXNMouSLyqijXvye1H64hnHhk5AG9q5vZeG1WGw4cCZ` (-$1.84 variance)
- `5ZazUichhVJSi76MdHtH5Wc26Juw1FudZevEDvFRpYCHGR3pLz8VKZad29irtyAw8LJAHSbMpeEyZ3syWMFPYCqW` (-$7.33 variance)
- `3e5ZuemJWLeyZnFCzyMhjGWQijcGdbbanSrJt4USuoUbC86p8oZdiQfQuKTza54MhtEpgTiKsxdJk53UznhgyHHx` (-$22.58 variance)
- **Total variance from BirdEye**: -$31.75

### 4. Why Path A Doesn't Catch These

Path A (net transfers multi-hop detection) runs AFTER implicit pricing. The log shows:
```
💱 Using implicit swap pricing for tx ... stable side TOTAL value = $656.02
✅ Implicit pricing complete: 2 events created (1 volatile + 1 stable)
```

Once implicit pricing handles a trade pair, it returns early and Path A never executes.

---

## The Fix

### Option 1: Modify `convert_transfer_with_implicit_price` (RECOMMENDED)

**File**: `zerion_client/src/lib.rs:2194-2264`

**Change**: When creating a BUY event with implicit pricing, populate swap_input fields with the stable side value.

**Current Code** (Lines 2246-2263):
```rust
Some(NewFinancialEvent {
    wallet_address: wallet_address.to_string(),
    token_address: mint_address.clone(),
    token_symbol: fungible_info.symbol.clone(),
    chain_id: chain_id.to_string(),
    event_type,
    quantity: amount,
    usd_price_per_token: Decimal::from_f64_retain(implicit_price).unwrap_or(Decimal::ZERO),
    usd_value: Decimal::from_f64_retain(stable_side_value_usd).unwrap_or(Decimal::ZERO),
    swap_input_token: None,      // ❌
    swap_input_quantity: None,   // ❌
    swap_input_usd_value: None,  // ❌
    swap_output_token: None,
    swap_output_quantity: None,
    swap_output_usd_value: None,
    timestamp: tx.attributes.mined_at,
    transaction_hash: tx.attributes.hash.clone(),
})
```

**Fixed Code**:
```rust
// Determine swap_input fields based on event type
let (swap_input_usd_value, swap_output_usd_value) = if event_type == NewEventType::Buy {
    // BUY: stable_side_value_usd is what was SPENT (swap input)
    (Some(Decimal::from_f64_retain(stable_side_value_usd).unwrap_or(Decimal::ZERO)), None)
} else {
    // SELL: stable_side_value_usd is what was RECEIVED (swap output)
    (None, Some(Decimal::from_f64_retain(stable_side_value_usd).unwrap_or(Decimal::ZERO)))
};

Some(NewFinancialEvent {
    wallet_address: wallet_address.to_string(),
    token_address: mint_address.clone(),
    token_symbol: fungible_info.symbol.clone(),
    chain_id: chain_id.to_string(),
    event_type,
    quantity: amount,
    usd_price_per_token: Decimal::from_f64_retain(implicit_price).unwrap_or(Decimal::ZERO),
    usd_value: Decimal::from_f64_retain(stable_side_value_usd).unwrap_or(Decimal::ZERO),
    swap_input_token: None,          // Could track stable currency symbol if needed
    swap_input_quantity: None,       // Could track stable currency quantity if needed
    swap_input_usd_value,            // ✅ Set to stable_side_value_usd for BUY
    swap_output_token: None,
    swap_output_quantity: None,
    swap_output_usd_value,           // ✅ Set to stable_side_value_usd for SELL
    timestamp: tx.attributes.mined_at,
    transaction_hash: tx.attributes.hash.clone(),
})
```

### Option 2: Enhance with Stable Currency Tracking (OPTIONAL)

We could also populate `swap_input_token` and `swap_input_quantity` by passing stable currency info to `convert_transfer_with_implicit_price`.

**Function Signature Change**:
```rust
fn convert_transfer_with_implicit_price(
    &self,
    tx: &ZerionTransaction,
    transfer: &ZerionTransfer,
    wallet_address: &str,
    chain_id: &str,
    stable_side_value_usd: f64,
    stable_currency_symbol: Option<String>,      // NEW
    stable_currency_quantity: Option<Decimal>,   // NEW
) -> Option<NewFinancialEvent>
```

**Benefits**:
- More complete audit trail
- Matches what Path A does
- Helps debugging

**Drawbacks**:
- More complex changes
- Requires passing stable currency info through call chain
- Not strictly necessary for P&L accuracy

---

## Testing Strategy

### 1. Unit Test
Create test case with known implicit pricing transaction:
- Input: Zerion transaction with stable currency on one side
- Expected: BUY event has `swap_input_usd_value` = stable side value
- Expected: SELL event has `swap_output_usd_value` = stable side value

### 2. Integration Test - MASHA Wallet
Re-run analysis for wallet `5ngDQ3vMT7GHeFvXP5GLX79t6fqG2t15kyQTtst9zFdw`:
- **Before Fix**: total_invested = $5,106.67 (variance: +$34.88)
- **After Fix**: total_invested = $5,071.79 (variance: $0)

Expected changes in P&L engine logs:
```
💱 Applied 4 multi-hop swap adjustments for MASHA (using actual spend amounts)
```

### 3. Regression Test - KITTY Wallet
Re-run analysis for wallet `8qGi6DpLzGs16PBTrEqfvRJP7jLePAYQnQG36oPjG7Cw`:
- Ensure total_invested remains unchanged
- Ensure no new multi-hop adjustments appear (unless they should)

### 4. Edge Cases
- SELL events with implicit pricing (should set swap_output, not swap_input)
- Multi-token stable sides (multiple stable currencies spent)
- Zero stable side value (division by zero check)

---

## Implementation Steps

1. **Make the core fix** (Option 1)
   - Modify `convert_transfer_with_implicit_price` lines 2246-2263
   - Add logic to set swap_input_usd_value for BUY events
   - Add logic to set swap_output_usd_value for SELL events

2. **Add logging**
   ```rust
   if event_type == NewEventType::Buy {
       info!(
           "  💱 Implicit pricing BUY: setting swap_input_usd_value=${:.4} (stable side)",
           stable_side_value_usd
       );
   }
   ```

3. **Test with MASHA wallet**
   - Run batch analysis
   - Check logs for "Applied X multi-hop swap adjustments"
   - Verify total_invested = $5,071.79

4. **Regression test with KITTY wallet**
   - Ensure no breaking changes
   - Verify P&L remains accurate

5. **(Optional) Enhance with Option 2**
   - Only if needed for better audit trail
   - Can be done in separate commit

---

## Expected Outcomes

### MASHA Wallet (5ngDQ3vMT7GHeFvXP5GLX79t6fqG2t15kyQTtst9zFdw)

**Before Fix**:
```
Total Invested: $5,106.67
- 4 events with implicit pricing: NO swap_input set
- P&L engine uses usd_value for all 7 BUY events
- No multi-hop adjustments logged
```

**After Fix**:
```
Total Invested: $5,071.79
- 4 events with implicit pricing: swap_input_usd_value SET
- P&L engine uses swap_input_usd_value for 4 events
- Logs: "Applied 4 multi-hop swap adjustments for MASHA"
```

**Variance Eliminated**: $34.88 → $0

### Impact on Other Transactions

**Transactions using Path A (net transfers)**: No change (already working)
**Transactions using Path C (standard)**: No change (no implicit pricing)
**Transactions using Path B (implicit pricing)**: ✅ Fixed!

---

## Rollback Plan

If the fix causes issues:

1. **Immediate**: Revert the changes to `convert_transfer_with_implicit_price`
2. **Fallback**: Use BirdEye enrichment for all transactions (slower but accurate)
3. **Investigation**: Check which transactions have wrong swap_input values

---

## Related Code & Commits

- **Original multi-hop fix** (P&L engine): commit `eac6fbf` (Oct 31, 2025)
- **Swap input tracking added**: commit `f2dc588` (Oct 28, 2025)
- **IN-side optimization removed**: commit `6be1cc2` (most recent)
  - This removal likely exposed the implicit pricing path bug
  - Before removal, Path A handled more cases
  - After removal, Path B (implicit pricing) handles more cases, exposing the missing swap_input issue

## Conclusion

This is a **surgical fix** that requires changing ~10 lines of code in one function. The fix aligns the implicit pricing path with how the net transfers path already works, ensuring that `swap_input_usd_value` is populated whenever we have accurate information about what was actually spent in a swap.

The P&L engine was designed to use this field (commit eac6fbf), but the data pipeline wasn't consistently populating it. This fix closes that gap.
