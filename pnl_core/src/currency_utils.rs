/// Shared utilities for identifying exchange currencies across the codebase
///
/// Exchange currencies (SOL, USDC, USDT, WETH, etc.) are used for trading/swapping
/// but are not investment assets themselves. They should be:
/// 1. Filtered from P&L calculation (already done in new_pnl_engine.rs)
/// 2. Skipped during transaction enrichment (saves BirdEye API calls)

/// Check if a token address is an exchange currency (used for trading, not investment)
/// Returns true if the address matches a known exchange currency on any supported chain
///
/// This function is used to:
/// - Filter tokens from P&L calculation (pnl_core)
/// - Skip enrichment for exchange currencies (zerion_client)
pub fn is_exchange_currency_address(token_address: &str) -> bool {
    // Check for known exchange currency addresses across chains
    // NOTE: SOL has multiple address formats in the wild, so we check all variations
    matches!(
        token_address,
        // Solana - Native & Stablecoins
        "So11111111111111111111111111111111111111112" |  // SOL (native, full base58)
        "11111111111111111111111111111111" |             // SOL (32 ones, truncated format)
        "11111111111111111111111111111112" |             // SOL (base58 decoded variant)
        "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB" | // USDT
        "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v" | // USDC

        // Ethereum - Wrapped & Stablecoins
        "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2" | // WETH
        "0xdAC17F958D2ee523a2206206994597C13D831ec7" | // USDT
        "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48" | // USDC
        "0x6B175474E89094C44Da98b954EedeAC495271d0F" | // DAI

        // Binance Smart Chain - Wrapped & Stablecoins
        "0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c" | // WBNB
        "0x55d398326f99059fF775485246999027B3197955" | // USDT
        "0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d" | // USDC
        "0x1AF3F329e8BE154074D8769D1FFa4eE058B1DBc3" | // DAI
        "0xe9e7CEA3DedcA5984780Bafc599bD69ADd087D56" | // BUSD (deprecated)

        // Base - Wrapped ETH & Stablecoins
        "0x4200000000000000000000000000000000000006" | // WETH
        "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913" | // USDC
        "0xfde4C96c8593536E31F229EA8f37b2ADa2699bb2"  // USDT
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_solana_currencies() {
        // SOL variants
        assert!(is_exchange_currency_address("So11111111111111111111111111111111111111112"));
        assert!(is_exchange_currency_address("11111111111111111111111111111111"));
        assert!(is_exchange_currency_address("11111111111111111111111111111112"));

        // Solana stablecoins
        assert!(is_exchange_currency_address("Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB")); // USDT
        assert!(is_exchange_currency_address("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")); // USDC
    }

    #[test]
    fn test_ethereum_currencies() {
        assert!(is_exchange_currency_address("0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2")); // WETH
        assert!(is_exchange_currency_address("0xdAC17F958D2ee523a2206206994597C13D831ec7")); // USDT
        assert!(is_exchange_currency_address("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48")); // USDC
        assert!(is_exchange_currency_address("0x6B175474E89094C44Da98b954EedeAC495271d0F")); // DAI
    }

    #[test]
    fn test_non_exchange_currency() {
        // Random token addresses should return false
        assert!(!is_exchange_currency_address("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"));
        assert!(!is_exchange_currency_address("0x1234567890123456789012345678901234567890"));
        assert!(!is_exchange_currency_address(""));
    }

    #[test]
    fn test_bsc_currencies() {
        assert!(is_exchange_currency_address("0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c")); // WBNB
        assert!(is_exchange_currency_address("0x55d398326f99059fF775485246999027B3197955")); // USDT
    }

    #[test]
    fn test_base_currencies() {
        assert!(is_exchange_currency_address("0x4200000000000000000000000000000000000006")); // WETH
        assert!(is_exchange_currency_address("0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913")); // USDC
    }
}
