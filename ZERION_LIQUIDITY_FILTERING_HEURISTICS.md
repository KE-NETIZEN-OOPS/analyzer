# Zerion API Liquidity Operation Filtering Heuristics

## Problem Statement

The Zerion API sometimes misclassifies liquidity pool operations (adding/removing liquidity) as regular "send", "receive", or "trade" operations. This causes these operations to be incorrectly included in P&L calculations as legitimate transfers or DEX swaps.

We've implemented three heuristics to detect and filter these misclassified liquidity operations.

---

## Heuristic 1: Liquidity Removal Misclassified as "Send"

**Pattern Detection:**
- `operation_type == "send"`
- Exactly 2 transfers, both with `direction == "out"`
- Involves 2 different tokens: base token (SOL/WSOL) + target token
- Both transfers go to the same recipient address (the pool contract)

**Example:**
```json
{
  "operation_type": "send",
  "transfers": [
    {"direction": "out", "symbol": "SOL", "quantity": 0.5, "recipient": "PoolAddress123"},
    {"direction": "out", "symbol": "KIND", "quantity": 10000, "recipient": "PoolAddress123"}
  ]
}
```

**Classification:** `DEPOSIT` (excluded from P&L)

---

## Heuristic 2: Liquidity Addition Misclassified as "Receive"

**Pattern Detection:**
- `operation_type == "receive"`
- Exactly 2 transfers, both with `direction == "in"`
- Involves 2 different tokens: base token (SOL/WSOL) + target token
- Both transfers come from the same sender address (the pool contract)

**Example:**
```json
{
  "operation_type": "receive",
  "transfers": [
    {"direction": "in", "symbol": "SOL", "quantity": 0.5, "sender": "PoolAddress123"},
    {"direction": "in", "symbol": "KIND", "quantity": 10000, "sender": "PoolAddress123"}
  ]
}
```

**Classification:** `DEPOSIT` (excluded from P&L)

---

## Heuristic 3: Liquidity Operations Misclassified as "Trade"

**Pattern Detection:**
- `operation_type == "trade"`
- Exactly 2 transfers with opposite directions (one "in", one "out")
- **One transfer involves SOL/WSOL with a tiny amount (< 0.001 SOL)**
- Sender of "in" transfer == Recipient of "out" transfer (same pool address)

**Key Insight:**
Liquidity operations involve dust/fee amounts of SOL (< 0.0001), while real DEX swaps involve meaningful amounts (> 0.1 SOL). The 0.001 threshold provides a safe margin.

**Example (Liquidity Operation):**
```json
{
  "operation_type": "trade",
  "transfers": [
    {"direction": "in", "symbol": "KIND", "quantity": 46681.531594, "sender": "PoolAddress"},
    {"direction": "out", "symbol": "SOL", "quantity": 0.00001621, "recipient": "PoolAddress"}
  ]
}
```
**Classification:** `DEPOSIT` (excluded from P&L)

**Example (Legitimate DEX Swap - NOT filtered):**
```json
{
  "operation_type": "trade",
  "transfers": [
    {"direction": "in", "symbol": "SOL", "quantity": 18.019810558, "sender": "JupiterRouter"},
    {"direction": "out", "symbol": "MASHA", "quantity": 288631.655632, "recipient": "JupiterRouter"}
  ]
}
```
**Classification:** `BUY` (included in P&L)

---

## Design Philosophy

These heuristics use **structural patterns** rather than checking for null/missing fields:
- We don't rely on `application_metadata` presence/absence (can be incomplete in legitimate transactions)
- We focus on economic patterns (dust amounts vs meaningful amounts)
- We analyze transaction structure (transfer directions, counterparty patterns)

This approach is robust against data completeness issues and works regardless of metadata availability.

---

## Questions for Zerion Team

1. **Are there plans to add a dedicated `operation_type` for liquidity operations** (e.g., `"liquidity_add"`, `"liquidity_remove"`)?

2. **Would it be possible to include pool-specific metadata** in `application_metadata` to distinguish between:
   - DEX aggregators (Jupiter, Raydium swaps)
   - Liquidity pools (Meteora, Orca LP operations)

3. **Are there edge cases we should be aware of** where these patterns might incorrectly filter legitimate operations?

4. **Do you have internal classification logic** we could leverage instead of client-side heuristics?

---

## Impact

With these heuristics:
- **KIND token wallet:** Filtered 35+ liquidity operations that were polluting P&L calculations
- **Jupiter trades:** All preserved correctly, no false positives
- **P&L accuracy:** Significantly improved by excluding non-trading activity

## Contact

For questions about these heuristics or to provide feedback, please reach out to [your contact info].
