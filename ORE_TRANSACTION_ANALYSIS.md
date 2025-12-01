# ORE Token Transaction Hash-by-Hash Comparison: Solscan vs Zerion

## Executive Summary

**Wallet:** `BTYAaV1cB9PLitzEvNkankUKxuT2Hs7oNtP2rM8ihMcv`
**Token:** ORE (`oreoU2P8bN6jkk3jbaiVxYnG1dCXcYxwhwyK9jSybcp`)

### Key Findings

- **Misclassification Rate:** 75% (6 out of 8 transactions found in Zerion)
- **Root Cause:** Zerion cannot distinguish between liquidity pool operations and DEX swaps when both involve the same address pattern (single counterparty)
- **Critical Pattern Identified:** Different counterparties for IN vs OUT transfers indicates liquidity operation

---

## Detailed Comparison Table

| Hash (first 20) | Solscan Classification | Zerion Type | Transfers | Match? | Reason |
|----------------|------------------------|-------------|-----------|--------|--------|
| 4YCqZKyeJmbB4noqN | **AGG TOKEN SWAP ✓** | trade | 2 | YES | Same counterparty (DF1ow4t...), balanced value |
| 5CugtDXQFe7DJ9oXoP | REMOVE LIQUIDITY/FEES | *(missing)* | - | N/A | Not in Zerion dataset |
| 4SBT3uvH9AgT6QDY3 | REMOVE LIQUIDITY/FEES | trade | 2 | **NO** | Different counterparties, tiny SOL amount |
| 5rTbXvQyGmZnzmzhV | REMOVE LIQUIDITY/FEES | receive | 1 | **NO** | Single-direction receive only |
| 4B5F6jB7g7gB1PcMGV | REMOVE LIQUIDITY/FEES | trade | 2 | **NO** | Different counterparties, tiny SOL amount |
| 2nHVBugnfGq6em6N8 | REMOVE LIQUIDITY/FEES | receive | 2 | **NO** | Both IN transfers from same sender |
| 3gAaFWbVfZoqDNHTa | REMOVE LIQUIDITY/FEES | trade | 2 | **NO** | Different counterparties, tiny SOL amount |
| 5LggA1BkkecftbNiJBp | ADD LIQUIDITY | *(missing)* | - | N/A | Not in Zerion dataset |
| 4FhzkbBrEkBQZjCyUU1 | **AGG TOKEN SWAP ✓** | trade | 2 | YES | Same counterparty (DF1ow4t...), balanced value |
| 2tEvaRAfMx6j8AKTpVg | REMOVE LIQUIDITY/FEES | trade | 3 | **NO** | Different counterparties, 3 transfers |
| QxPoFQR5Jhkxz6DMTn | ADD LIQUIDITY | *(missing)* | - | N/A | Not in Zerion dataset |

---

## Pattern Analysis

### Valid Swaps (Correctly Identified)

#### Transaction 1: `4YCqZKyeJmbB4noqN...`
```
Operation: trade ✓
Transfers: 2
  IN:  0.055 ORE    from DF1ow4tspfHX9JwWJsAb... ($11.84)
  OUT: 11.84 USDC   to   DF1ow4tspfHX9JwWJsAb... ($11.84)

✓ SAME counterparty for both IN and OUT
✓ Balanced USD value (0% imbalance)
✓ Meaningful amounts (not dust)
```

#### Transaction 2: `4FhzkbBrEkBQZjCyUU1...`
```
Operation: trade ✓
Transfers: 2
  IN:  0.199 USDC   from DF1ow4tspfHX9JwWJsAb... ($0.20)
  OUT: 0.0005 ORE   to   DF1ow4tspfHX9JwWJsAb... ($0.20)

✓ SAME counterparty for both IN and OUT
✓ Balanced USD value (0% imbalance)
✓ Meaningful amounts (not dust)
```

**Key Characteristics:**
- **Single counterparty** handles both sides (likely Jupiter aggregator address)
- **Value balanced** (IN value ≈ OUT value)
- **No dust amounts**

---

### Liquidity Operations Misclassified as "trade"

#### Transaction 1: `4SBT3uvH9AgT6QDY3...` (Solscan: REMOVE LIQUIDITY/FEES)
```
Operation: trade ✗ (should be liquidity op)
Transfers: 2
  IN:  4.329 ORE    from GeyqR67LB7FiYmi6xFp8... ($0.0039)
  OUT: 0.000025 SOL to   3AVi9Tg9Uo68tJfuvoKv... ($0.0039)

✗ DIFFERENT counterparties for IN vs OUT
✗ Tiny SOL amount (0.000025 SOL = dust/fee)
✗ Massive ORE quantity but valued at $0.0009 per token (liquidity pool pricing)
```

#### Transaction 2: `4B5F6jB7g7gB1PcMGV...` (Solscan: REMOVE LIQUIDITY/FEES) - **User's failing TX**
```
Operation: trade ✗ (should be liquidity op)
Transfers: 2
  IN:  4.469 ORE    from GeyqR67LB7FiYmi6xFp8... ($0.0016)
  OUT: 0.000011 SOL to   3AVi9Tg9Uo68tJfuvoKv... ($0.0016)

✗ DIFFERENT counterparties for IN vs OUT
✗ Tiny SOL amount (0.000011 SOL = dust/fee)
✗ ORE valued at $0.0004 per token (liquidity pool pricing)
```

#### Transaction 3: `3gAaFWbVfZoqDNHTa...` (Solscan: REMOVE LIQUIDITY/FEES) - **User's failing TX**
```
Operation: trade ✗ (should be liquidity op)
Transfers: 2
  IN:  2.079 ORE    from GeyqR67LB7FiYmi6xFp8... ($0.0008)
  OUT: 0.000005 SOL to   96gYZGLnJYVFmbjzopPS... ($0.0008)

✗ DIFFERENT counterparties for IN vs OUT
✗ Tiny SOL amount (0.000005 SOL = dust/fee)
✗ ORE valued at $0.0004 per token
```

#### Transaction 4: `2tEvaRAfMx6j8AKTpVg...` (Solscan: REMOVE LIQUIDITY/FEES)
```
Operation: trade ✗ (should be liquidity op)
Transfers: 3
  IN:  1638.31 USDC from GeyqR67LB7FiYmi6xFp8... ($1639.15)
  IN:  0.0005 ORE   from GeyqR67LB7FiYmi6xFp8... (no price)
  OUT: 0.000018 SOL to   DttWaMuVvTiduZRnguLF... ($0.003)

✗ DIFFERENT counterparties for IN vs OUT
✗ Tiny SOL amount (0.000018 SOL = dust/fee)
✗ Three transfers (complex liquidity operation)
✗ Massive value imbalance ($1639 IN, $0.003 OUT)
```

**Key Characteristics:**
- **Different counterparties** for IN and OUT transfers
- **One transfer is dust** (< 0.0001 SOL)
- **ORE pricing anomaly** ($0.0004-$0.0009 vs market $215-$399)
- **Same source address** (`GeyqR67LB7...`) across all liquidity ops

---

### Liquidity Operations Misclassified as "receive"

#### Transaction 1: `5rTbXvQyGmZnzmzhV...` (Solscan: REMOVE LIQUIDITY/FEES)
```
Operation: receive ✗ (should be liquidity op)
Transfers: 1
  IN:  0.0086 ORE from GeyqR67LB7FiYmi6xFp8... (no price)

✗ Single-direction receive only
✗ No corresponding OUT transfer
✗ No price data available
```

#### Transaction 2: `2nHVBugnfGq6em6N8...` (Solscan: REMOVE LIQUIDITY/FEES)
```
Operation: receive ✗ (should be liquidity op)
Transfers: 2
  IN:  0.042 ORE   from GeyqR67LB7FiYmi6xFp8... (no price)
  IN:  11.84 USDC  from GeyqR67LB7FiYmi6xFp8... ($11.83)

✗ Both transfers are IN from same source
✗ Liquidity pool returning both assets
✗ ORE has no price data
```

---

## Counterparty Analysis

### Valid Swap Counterparty (AGG TOKEN SWAP)
```
Address: DF1ow4tspfHX9JwWJsAb9epbkA8hmpSEAtxXy1V27QBH
Appears in: 2 valid swaps (both correctly identified)
Role: Handles BOTH sides of swap (likely Jupiter router)

Pattern:
  - 4YCqZKye... | AGG TOKEN SWAP | Zerion: trade ✓
  - 4FhzkbBr... | AGG TOKEN SWAP | Zerion: trade ✓
```

### Liquidity Pool Source (REMOVE LIQUIDITY)
```
Address: GeyqR67LB7FiYmi6xFp8q3Ha1359xjiCHbFFqifJonfB
Appears in: 6 liquidity operations (all misclassified)
Role: LP token source, provides assets back to wallet

Pattern:
  - 4SBT3uvH... | REMOVE LIQUIDITY | Zerion: trade ✗
  - 4B5F6jB7... | REMOVE LIQUIDITY | Zerion: trade ✗
  - 5rTbXvQy... | REMOVE LIQUIDITY | Zerion: receive ✗
  - 2nHVBugn... | REMOVE LIQUIDITY | Zerion: receive ✗
  - 3gAaFWbV... | REMOVE LIQUIDITY | Zerion: trade ✗
  - 2tEvaRAf... | REMOVE LIQUIDITY | Zerion: trade ✗
```

### Liquidity Fee Recipients (Different addresses)
```
Address: 3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT
Receives: Tiny SOL amounts in 2 transactions
Role: Fee recipient for liquidity operations

Address: 96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5
Receives: Tiny SOL amounts in 1 transaction
Role: Fee recipient for liquidity operations

Address: DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL
Receives: Tiny SOL amounts in 1 transaction
Role: Fee recipient for liquidity operations
```

---

## Statistical Summary

### Overall Statistics
- **Total transactions in Solscan screenshot:** 11
- **Found in Zerion data:** 8
- **Missing from Zerion:** 3 (27%)

### Solscan Ground Truth
- **Valid swaps (AGG TOKEN SWAP):** 2
- **Liquidity operations:** 9
  - REMOVE LIQUIDITY/FEES: 7
  - ADD LIQUIDITY: 2

### Zerion Classifications (for 8 found transactions)
- **trade:** 6 (4 misclassified + 2 correct)
- **receive:** 2 (both misclassified)

### Accuracy Metrics
- **Correctly classified:** 2/8 = 25%
- **Misclassified:** 6/8 = **75%**
- **False positives (liquidity as trade):** 4 transactions
- **False positives (liquidity as receive):** 2 transactions

---

## Why Zerion Misclassifies

### The Core Problem

Zerion's classification logic appears to rely on:
1. **Transfer direction patterns** (in/out/both)
2. **Same counterparty = trade** assumption

This breaks down for liquidity operations because:
- **Valid swaps:** Aggregator address (e.g., Jupiter) handles both IN and OUT → classified as "trade" ✓
- **Liquidity removal:** Pool returns assets (IN), separate fee recipient (OUT) → classified as "trade" ✗
- **Liquidity addition:** Assets sent to pool (OUT) → classified as "send" ✗
- **Liquidity withdrawal:** Assets received from pool (IN) → classified as "receive" ✗

### Missing Detection Signals

Zerion does NOT appear to check:
1. **Counterparty mismatch** (different addresses for IN vs OUT)
2. **Dust amounts** (< 0.0001 SOL = fee/rent, not trade value)
3. **Price anomalies** (ORE at $0.0004 vs market $215)
4. **Transfer count** (3+ transfers often indicate complex operations)
5. **Repeated addresses** (GeyqR67L... appears in all liquidity ops)

---

## Heuristic Improvements

### Proposed: Heuristic 4 - Different Counterparty Detection

```rust
// Detect liquidity operations misclassified as trade
if operation_type == "trade" 
   && transfers.len() >= 2 
   && has_opposite_directions(transfers) {
    
    let in_counterparties = get_counterparties_for_direction(transfers, "in");
    let out_counterparties = get_counterparties_for_direction(transfers, "out");
    
    // If IN and OUT go to different addresses, likely liquidity operation
    if !in_counterparties.intersection(&out_counterparties).is_empty() {
        // This is a swap (same counterparty)
        return Classification::Trade;
    } else {
        // Different counterparties = liquidity operation
        return Classification::Deposit; // or LiquidityOperation
    }
}
```

### Proposed: Enhanced Dust Detection

Update Heuristic 3 to be more aggressive:

```rust
// Check for dust amounts in ANY token (not just SOL)
let has_dust_transfer = transfers.iter().any(|t| {
    let value_usd = t.value.unwrap_or(0.0);
    value_usd < 0.01  // Less than 1 cent = dust
});

if has_dust_transfer && transfers.len() >= 2 {
    // Likely liquidity operation
    return Classification::Deposit;
}
```

### Proposed: Heuristic 5 - Price Anomaly Detection

```rust
// Detect when token price is dramatically different from market
// (indicates LP internal pricing, not real market)
for transfer in transfers {
    if let (Some(price), Some(market_price)) = (transfer.price, get_market_price(transfer.symbol)) {
        let price_ratio = (price / market_price).max(market_price / price);
        
        if price_ratio > 100.0 {  // 100x difference = anomaly
            // This is LP internal pricing, not a market trade
            return Classification::Deposit;
        }
    }
}
```

---

## Recommendations

### Immediate Fixes (High Priority)

1. **Implement Heuristic 4:** Check for different counterparties in "trade" operations
   - Impact: Would correctly filter 4/6 misclassifications (67% improvement)
   
2. **Enhance dust detection:** Current 0.001 SOL threshold is too loose
   - Lower to 0.0001 SOL or $0.01 USD value
   - Impact: Would catch the ORE liquidity ops with tiny SOL fees

3. **Add known liquidity pool addresses to filter list:**
   - `GeyqR67LB7FiYmi6xFp8q3Ha1359xjiCHbFFqifJonfB` (ORE liquidity pool)
   - Any transaction with this address as counterparty = liquidity operation

### Medium-Term Improvements

4. **Implement price anomaly detection**
   - Flag transactions where token price differs >100x from market
   - Would catch ORE valued at $0.0004 when market is $215

5. **Add transfer count heuristic**
   - 3+ transfers often indicate complex liquidity operations
   - Would catch transaction `2tEvaRAf...` (3 transfers, massive value imbalance)

6. **Track repeated counterparty addresses**
   - If same address appears in 5+ transactions as liquidity source, flag it
   - Build a dynamic blocklist of LP addresses

### Long-Term Solutions

7. **Request Zerion API enhancement:**
   - Add dedicated `operation_type` values: `liquidity_add`, `liquidity_remove`
   - Include pool metadata in `application_metadata`

8. **Implement machine learning classifier:**
   - Train on Solscan ground truth data
   - Features: counterparty patterns, value ratios, dust amounts, price deltas
   - Would adapt to new LP patterns automatically

---

## Test Cases for Validation

After implementing the improvements, test against these ORE transactions:

### Should PASS (Not filtered)
- `4YCqZKyeJmbB4noqN...` - Valid swap with Jupiter
- `4FhzkbBrEkBQZjCyUU1...` - Valid swap with Jupiter

### Should FILTER (Liquidity operations)
- `4SBT3uvH9AgT6QDY3...` - Different counterparties + dust SOL
- `4B5F6jB7g7gB1PcMGV...` - Different counterparties + dust SOL (user's failing TX)
- `3gAaFWbVfZoqDNHTa...` - Different counterparties + dust SOL (user's failing TX)
- `2tEvaRAfMx6j8AKTpVg...` - 3 transfers + different counterparties
- `5rTbXvQyGmZnzmzhV...` - Single-direction receive only
- `2nHVBugnfGq6em6N8...` - Both IN from same LP source

---

## Appendix: Full Transaction Hashes

```
4YCqZKyeJmbB4noqNmWfzuvwydztrJjAGahmiAtPwKUZPmhtGyijqH4hsunPbWYs5o2A6KRpmMSTTbTtjMdEU73s
4SBT3uvH9AgT6QDY3UTXNRvgPLdNt3c5FQEdvX29VCGeCyccbwhKABJ68zvTHLGjRUUbdAuYrafezqRzLVe3tmmg
4B5F6jB7g7gB1PcMGVNZzTbPVE8KoWccJMLCFxoePbAJD56qcK1p3YyNo5GWoLtPSkrLyYMMvgJsDUUvCsPuiwgv
5rTbXvQyGmZnzmzhVQPAKaEnQt7u8FKe7xE9iTJbhRiyi7a8YmQpd6GDYQwxRAgQPypXviSWAa6sB1L8PW7mYKko
2nHVBugnfGq6em6N8e4YYr26FvhDX7R3DUsC1kdMgn48E9s2enFxMDzkhkmBbJRGZpWS7WKktaY3wSirpjnQsZUE
3gAaFWbVfZoqDNHTaDyGN8pbGAh2d33VqgqfrkbSczQ4KccfjwUsrEiwPiVeBRE7ygvEdudT61noGr891baN8Vt7
4FhzkbBrEkBQZjCyUU161vJKduFjNaKXgT3BQsE3xefpx53UPvy1Z29JCQHGWBYdjg8HmtM6tqjJpUoSfM84SBr9
2tEvaRAfMx6j8AKTpVgPW3GYci8uhojvuPkUTWNrmADn1enpKa5mZrtGMsUESDm3UUi2fwTPyLW7v7j3zkgtL4J1
```

---

## Contact

For questions or to provide feedback on this analysis, contact the development team.

Generated: 2025-11-26
