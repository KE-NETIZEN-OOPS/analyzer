use anyhow::Result;
use base64::{engine::general_purpose, Engine as _};
use chrono::{DateTime, Utc};
use config_manager::normalize_chain_for_zerion;
use pnl_core::{NewEventType, NewFinancialEvent};
use reqwest::{header::HeaderMap, Client};
use retry_utils::{retry_with_backoff, RetryableError, RetryConfig};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub mod time_utils;
use tracing::{debug, error, info, warn};

#[derive(Error, Debug)]
pub enum ZerionError {
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("JSON parsing failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("API error: {message}")]
    Api { message: String },
    #[error("No transaction data found")]
    NoData,
    #[error("Configuration error: {0}")]
    Config(String),
    #[error("Invalid time range: {0}")]
    InvalidTimeRange(String),
    #[error("Invalid chain parameter: {0}")]
    InvalidChain(String),
    #[error("Rate limit exceeded (429)")]
    RateLimit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionTransaction {
    #[serde(rename = "type")]
    pub transaction_type: String,
    pub id: String,
    pub attributes: ZerionTransactionAttributes,
    pub relationships: Option<ZerionRelationships>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionRelationships {
    pub chain: Option<ZerionChainRelation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionChainRelation {
    pub data: ZerionChainData,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionChainData {
    #[serde(rename = "type")]
    pub chain_type: String,
    pub id: String,  // This is the chain_id like "solana", "ethereum", etc.
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionTransactionAttributes {
    pub operation_type: String,
    pub hash: String,
    pub mined_at_block: i64,
    pub mined_at: DateTime<Utc>,
    pub sent_from: String,
    pub sent_to: String,
    pub status: String,
    pub nonce: i32,
    pub fee: ZerionFee,
    pub transfers: Vec<ZerionTransfer>,
    pub approvals: Vec<serde_json::Value>, // Not used for our purposes
    pub flags: ZerionFlags,
    pub acts: Vec<ZerionAct>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionFee {
    pub fungible_info: ZerionFungibleInfo,
    pub quantity: ZerionQuantity,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionTransfer {
    pub fungible_info: Option<ZerionFungibleInfo>,
    pub direction: String,
    pub quantity: ZerionQuantity,
    pub value: Option<f64>,
    pub price: Option<f64>,
    pub sender: String,
    pub recipient: String,
    pub act_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionFlags {
    pub is_trash: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionAct {
    pub id: String,
    #[serde(rename = "type")]
    pub act_type: String,
    pub application_metadata: Option<ZerionApplicationMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionApplicationMetadata {
    pub contract_address: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionFungibleInfo {
    pub id: String,
    pub name: String,
    pub symbol: String,
    pub description: Option<String>,
    pub icon: Option<ZerionIcon>,
    pub flags: ZerionFungibleFlags,
    pub implementations: Vec<ZerionImplementation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionIcon {
    pub url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionFungibleFlags {
    pub verified: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionImplementation {
    pub chain_id: String,
    pub address: Option<String>,
    pub decimals: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionQuantity {
    pub int: String,
    pub decimals: u8,
    pub float: f64,
    pub numeric: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionResponse {
    pub data: Vec<ZerionTransaction>,
    pub links: ZerionLinks,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerionLinks {
    pub next: Option<String>,
    pub prev: Option<String>,
}

/// Multi-hop swap context for transactions needing enrichment
#[derive(Debug, Clone)]
pub struct MultiHopSwapContext {
    pub tx_hash: String,
    pub tx_id: String,
    pub timestamp: DateTime<Utc>,
    pub chain_id: String,
    pub all_transfers: Vec<TransferSummary>,  // All transfers in the transaction
}

/// Result of conversion with enrichment tracking
#[derive(Debug, Clone)]
pub struct ConversionResult {
    pub events: Vec<NewFinancialEvent>,
    pub skipped_transactions: Vec<SkippedTransactionInfo>,
    pub incomplete_trades_count: u32,  // Count of trades with only OUT transfers (no IN side)
    pub multi_hop_contexts: HashMap<String, MultiHopSwapContext>,  // tx_hash → context
}

/// Summary of a transfer for multi-hop context tracking
#[derive(Debug, Clone)]
pub struct TransferSummary {
    pub token_address: String,
    pub token_symbol: String,
    pub direction: String,  // "in" or "out"
    pub quantity: Decimal,
    pub usd_value: Option<f64>,
}

/// Information about a skipped transaction that needs price enrichment
#[derive(Debug, Clone)]
pub struct SkippedTransactionInfo {
    pub zerion_tx_id: String,
    pub tx_hash: String,              // Solana signature for BirdEye historical price lookup
    pub wallet_address: String,
    pub token_mint: String,
    pub token_symbol: String,
    pub token_amount: Decimal,
    pub event_type: NewEventType,     // Buy/Sell/Receive
    pub timestamp: DateTime<Utc>,
    pub unix_timestamp: i64,
    pub chain_id: String,
    pub skip_reason: String,

    // === MULTI-HOP SWAP CONTEXT ===
    // For transactions where both sides need enrichment (e.g., USDUC → SOL → INFINITY)
    pub is_multi_hop_swap: bool,
    pub swap_input_token: Option<String>,
    pub swap_input_quantity: Option<Decimal>,
    // Store all other transfers in same transaction to calculate OUT-side value after enrichment
    pub other_transfers_in_tx: Vec<TransferSummary>,
}

/// Metadata about transaction fetching operation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchMetadata {
    /// Number of transactions actually fetched
    pub transactions_fetched: usize,
    /// Why the fetching stopped
    pub stopped_reason: StopReason,
    /// Time range that was requested (e.g., "6m")
    pub time_range_requested: Option<String>,
    /// Transaction limit that was requested
    pub transaction_limit_requested: Option<usize>,
}

/// Reason why transaction fetching stopped
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum StopReason {
    /// Fetched all transactions within the specified timeframe
    TimeRangeExhausted,
    /// Hit the transaction limit cap before exhausting the timeframe
    TransactionLimitReached,
    /// Both conditions were met at the same time
    BothConditionsMet,
    /// Wallet has no more transactions to fetch
    NoMoreData,
    /// Single fetch completed (when neither time range nor limit specified)
    CompletedWithDefaults,
}

/// Paired IN and OUT transfers for a trade (same act_id)
#[derive(Debug, Clone)]
struct TradePair<'a> {
    in_transfers: Vec<&'a ZerionTransfer>,
    out_transfers: Vec<&'a ZerionTransfer>,
    act_id: String,
}

/// Known stable currencies with reliable prices (native currencies, wrapped tokens, stablecoins)
/// Covers: Solana, Ethereum, Base, Binance Smart Chain
const STABLE_CURRENCIES: &[&str] = &[
    // === SOLANA ===
    // Native & Wrapped SOL
    "So11111111111111111111111111111111111111112",  // Wrapped SOL
    "11111111111111111111111111111111",              // Native SOL
    // Stablecoins
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", // USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB", // USDT
    "4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU", // USDC (native)
    // Liquid Staking Tokens (behave like native)
    "mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So",  // mSOL (Marinade)
    "7dHbWXmci3dT8UFYWYZweBLXgycu7Y3iL6trKn1Y7ARj", // stSOL (Lido)
    "J1toso1uCk3RLmjorhTtrVwY9HJ7X8V9yYac6Y7kGCPn", // jitoSOL

    // === ETHEREUM ===
    // Native & Wrapped ETH
    "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2", // WETH
    "0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE", // ETH (placeholder)
    // Stablecoins
    "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48", // USDC
    "0xdAC17F958D2ee523a2206206994597C13D831ec7", // USDT
    "0x6B175474E89094C44Da98b954EedeAC495271d0F", // DAI
    "0x4Fabb145d64652a948d72533023f6E7A623C7C53", // BUSD
    "0x853d955aCEf822Db058eb8505911ED77F175b99e", // FRAX
    // Liquid Staking ETH
    "0xae7ab96520DE3A18E5e111B5EaAb095312D7fE84", // stETH (Lido)
    "0xBe9895146f7AF43049ca1c1AE358B0541Ea49704", // cbETH (Coinbase)
    "0xac3E018457B222d93114458476f3E3416Abbe38F", // sfrxETH (Frax)

    // === BASE ===
    // Native & Wrapped ETH on Base
    "0x4200000000000000000000000000000000000006", // WETH (Base)
    // Stablecoins on Base
    "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", // USDC (Base native)
    "0xd9aAEc86B65D86f6A7B5B1b0c42FFA531710b6CA", // USDbC (Bridged USDC)

    // === BINANCE SMART CHAIN ===
    // Native & Wrapped BNB
    "0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c", // WBNB
    // Stablecoins
    "0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d", // USDC (BSC)
    "0x55d398326f99059fF775485246999027B3197955", // USDT (BSC)
    "0xe9e7CEA3DedcA5984780Bafc599bD69ADd087D56", // BUSD (BSC)
    "0x1AF3F329e8BE154074D8769D1FFa4eE058B1DBc3", // DAI (BSC)
];

/// Helper function to classify Zerion errors for retry strategy
fn classify_zerion_error(error: &ZerionError) -> RetryableError {
    match error {
        ZerionError::RateLimit => RetryableError::RateLimit,
        ZerionError::Api { message } if message.contains("HTTP 5") || message.starts_with("HTTP 5") => {
            RetryableError::ServerError
        }
        ZerionError::Http(_) => RetryableError::Timeout,
        _ => RetryableError::Other,
    }
}

/// Retry configuration for critical Zerion operations
/// Max delays: Rate Limit = 2s, Server Error = 1.2s, Timeout = 1s
fn get_zerion_retry_config() -> RetryConfig {
    RetryConfig {
        max_attempts: 3,
        rate_limit_delays_ms: vec![500, 1000, 2000],
        server_error_delays_ms: vec![300, 600, 1200],
        timeout_delays_ms: vec![500, 1000],
    }
}

#[derive(Clone)]
pub struct ZerionClient {
    client: Client,
    base_url: String,
    #[allow(dead_code)]
    api_key: String,
    page_size: u32,
    operation_types: String,
    chain_ids: String,
    trash_filter: String,
}

impl ZerionClient {
    pub fn new(
        base_url: String,
        api_key: String,
        page_size: u32,
        operation_types: String,
        chain_ids: String,
        trash_filter: String,
    ) -> Result<Self> {
        let mut headers = HeaderMap::new();

        // Create Basic Auth header
        let auth_string = format!("{}:", api_key);
        let encoded = general_purpose::STANDARD.encode(auth_string.as_bytes());
        let auth_header = format!("Basic {}", encoded);

        headers.insert(
            "Authorization",
            auth_header
                .parse()
                .map_err(|e| ZerionError::Config(format!("Invalid auth header: {}", e)))?,
        );

        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(120))
            .default_headers(headers)
            .build()?;

        Ok(Self {
            client,
            base_url,
            api_key,
            page_size,
            operation_types,
            chain_ids,
            trash_filter,
        })
    }

    /// Get wallet transactions for a specific chain (with retry)
    pub async fn get_wallet_transactions_for_chain(
        &self,
        wallet_address: &str,
        currency: &str,
        chain_id: &str,
    ) -> Result<Vec<ZerionTransaction>, ZerionError> {
        let wallet_owned = wallet_address.to_string();
        let currency_owned = currency.to_string();
        let chain_owned = chain_id.to_string();

        retry_with_backoff(
            || self.get_wallet_transactions_for_chain_internal(&wallet_owned, &currency_owned, &chain_owned),
            &get_zerion_retry_config(),
            classify_zerion_error,
        )
        .await
    }

    /// Internal implementation of get_wallet_transactions_for_chain (without retry)
    async fn get_wallet_transactions_for_chain_internal(
        &self,
        wallet_address: &str,
        currency: &str,
        chain_id: &str,
    ) -> Result<Vec<ZerionTransaction>, ZerionError> {
        // Final normalization before Zerion API call - this is the critical layer
        let original_chain = chain_id.to_string();
        let normalized_chain = normalize_chain_for_zerion(chain_id)
            .map_err(|e| ZerionError::InvalidChain(e))?;

        if original_chain != normalized_chain {
            info!(
                "Final chain normalization at Zerion client: '{}' -> '{}'",
                original_chain, normalized_chain
            );
        }

        let start_time = std::time::Instant::now();
        let mut all_transactions = Vec::new();
        let mut page_num = 1u32;
        let mut next_url = Some(format!(
            "{}/v1/wallets/{}/transactions/?currency={}&page[size]={}&filter[chain_ids]={}&filter[trash]={}&filter[operation_types]={}",
            self.base_url, wallet_address, currency, self.page_size, normalized_chain, self.trash_filter, self.operation_types
        ));

        info!(
            "🔄 Starting unlimited transaction fetch for wallet: {} on chain: {}",
            wallet_address, normalized_chain
        );
        info!(
            "🎯 Filters: page_size={}, chain={}, trash={}, types={}",
            self.page_size, normalized_chain, self.trash_filter, self.operation_types
        );

        while let Some(url) = next_url.take() {
            let page_start = std::time::Instant::now();

            info!("📄 Page {}: Fetching from Zerion API...", page_num);
            debug!("🌐 URL: {}", url);

            let response = self.client.get(&url).send().await?;

            if !response.status().is_success() {
                let status = response.status();
                let text = response.text().await.unwrap_or_default();

                // Check for rate limit (429)
                if status.as_u16() == 429 {
                    error!("⏱️  Rate limit hit on page {}", page_num);
                    return Err(ZerionError::RateLimit);
                }

                error!(
                    "❌ Zerion API error {} on page {}: {}",
                    status, page_num, text
                );
                return Err(ZerionError::Api {
                    message: format!("HTTP {}: {}", status, text),
                });
            }

            let response_text = response.text().await?;
            debug!(
                "📄 Page {}: Response size: {} bytes",
                page_num,
                response_text.len()
            );

            let zerion_response: ZerionResponse = match serde_json::from_str(&response_text) {
                Ok(response) => response,
                Err(e) => {
                    error!("❌ JSON parsing failed on page {}: {}", page_num, e);
                    error!(
                        "🔍 Response snippet: {}",
                        &response_text.chars().take(500).collect::<String>()
                    );
                    return Err(ZerionError::Json(e));
                }
            };

            if zerion_response.data.is_empty() {
                info!(
                    "📄 Page {}: No more transactions, stopping pagination",
                    page_num
                );
                break;
            }

            let page_elapsed = page_start.elapsed();
            let has_next = zerion_response.links.next.is_some();

            info!(
                "📄 Page {}: Fetched {} transactions in {}ms, has_next: {}",
                page_num,
                zerion_response.data.len(),
                page_elapsed.as_millis(),
                has_next
            );

            all_transactions.extend(zerion_response.data);

            // Use the complete next URL provided by Zerion API
            next_url = zerion_response.links.next;
            if next_url.is_some() {
                debug!("🔗 Next URL available for page {}", page_num + 1);
            }

            page_num += 1;
        }

        let total_elapsed = start_time.elapsed();
        let avg_per_page = if page_num > 1 {
            total_elapsed.as_millis() / (page_num - 1) as u128
        } else {
            0
        };

        info!(
            "📊 Pagination Summary: {} pages, {} total transactions in {}ms",
            page_num - 1,
            all_transactions.len(),
            total_elapsed.as_millis()
        );
        info!(
            "⏱️ Performance: avg {}ms per page, {} transactions/second",
            avg_per_page,
            if total_elapsed.as_secs() > 0 {
                all_transactions.len() as u64 / total_elapsed.as_secs()
            } else {
                0
            }
        );

        Ok(all_transactions)
    }

    /// Get wallet transactions across all configured chains (with retry)
    pub async fn get_wallet_transactions(
        &self,
        wallet_address: &str,
        currency: &str,
    ) -> Result<Vec<ZerionTransaction>, ZerionError> {
        let wallet_owned = wallet_address.to_string();
        let currency_owned = currency.to_string();

        retry_with_backoff(
            || self.get_wallet_transactions_internal(&wallet_owned, &currency_owned),
            &get_zerion_retry_config(),
            classify_zerion_error,
        )
        .await
    }

    /// Internal implementation of get_wallet_transactions (without retry)
    async fn get_wallet_transactions_internal(
        &self,
        wallet_address: &str,
        currency: &str,
    ) -> Result<Vec<ZerionTransaction>, ZerionError> {
        let start_time = std::time::Instant::now();
        let mut all_transactions = Vec::new();
        let mut page_num = 1u32;
        let mut next_url = Some(format!(
            "{}/v1/wallets/{}/transactions/?currency={}&page[size]={}&filter[chain_ids]={}&filter[trash]={}&filter[operation_types]={}",
            self.base_url, wallet_address, currency, self.page_size, self.chain_ids, self.trash_filter, self.operation_types
        ));

        info!(
            "🔄 Starting unlimited transaction fetch for wallet: {}",
            wallet_address
        );
        info!(
            "🎯 Filters: page_size={}, chain={}, trash={}, types={}",
            self.page_size, self.chain_ids, self.trash_filter, self.operation_types
        );

        while let Some(url) = next_url.take() {
            let page_start = std::time::Instant::now();

            info!("📄 Page {}: Fetching from Zerion API...", page_num);
            debug!("🌐 URL: {}", url);

            let response = self.client.get(&url).send().await?;

            if !response.status().is_success() {
                let status = response.status();
                let text = response.text().await.unwrap_or_default();

                // Check for rate limit (429)
                if status.as_u16() == 429 {
                    error!("⏱️  Rate limit hit on page {}", page_num);
                    return Err(ZerionError::RateLimit);
                }

                error!(
                    "❌ Zerion API error {} on page {}: {}",
                    status, page_num, text
                );
                return Err(ZerionError::Api {
                    message: format!("HTTP {}: {}", status, text),
                });
            }

            let response_text = response.text().await?;
            debug!(
                "📄 Page {}: Response size: {} bytes",
                page_num,
                response_text.len()
            );

            let zerion_response: ZerionResponse = match serde_json::from_str(&response_text) {
                Ok(response) => response,
                Err(e) => {
                    error!("❌ JSON parsing failed on page {}: {}", page_num, e);
                    error!(
                        "🔍 Response snippet: {}",
                        &response_text.chars().take(500).collect::<String>()
                    );
                    return Err(ZerionError::Json(e));
                }
            };

            if zerion_response.data.is_empty() {
                info!(
                    "📄 Page {}: No more transactions, stopping pagination",
                    page_num
                );
                break;
            }

            let page_elapsed = page_start.elapsed();
            let has_next = zerion_response.links.next.is_some();

            info!(
                "📄 Page {}: Fetched {} transactions in {}ms, has_next: {}",
                page_num,
                zerion_response.data.len(),
                page_elapsed.as_millis(),
                has_next
            );

            all_transactions.extend(zerion_response.data);

            // Use the complete next URL provided by Zerion API
            next_url = zerion_response.links.next;
            if next_url.is_some() {
                debug!("🔗 Next URL available for page {}", page_num + 1);
            }

            page_num += 1;
        }

        let total_elapsed = start_time.elapsed();
        let avg_per_page = if page_num > 1 {
            total_elapsed.as_millis() / (page_num - 1) as u128
        } else {
            0
        };

        info!(
            "📊 Pagination Summary: {} pages, {} total transactions in {}ms",
            page_num - 1,
            all_transactions.len(),
            total_elapsed.as_millis()
        );
        info!(
            "⏱️ Performance: avg {}ms per page, {} transactions/second",
            avg_per_page,
            if total_elapsed.as_secs() > 0 {
                all_transactions.len() as u64 / total_elapsed.as_secs()
            } else {
                0
            }
        );

        Ok(all_transactions)
    }


    /// Get wallet transactions with a limit (with retry)
    pub async fn get_wallet_transactions_with_limit(
        &self,
        wallet_address: &str,
        currency: &str,
        limit: usize,
        chain_id: Option<&str>,
    ) -> Result<Vec<ZerionTransaction>, ZerionError> {
        let wallet_owned = wallet_address.to_string();
        let currency_owned = currency.to_string();
        let chain_owned = chain_id.map(|s| s.to_string());

        retry_with_backoff(
            || self.get_wallet_transactions_with_limit_internal(&wallet_owned, &currency_owned, limit, chain_owned.as_deref()),
            &get_zerion_retry_config(),
            classify_zerion_error,
        )
        .await
    }

    /// Internal implementation of get_wallet_transactions_with_limit (without retry)
    async fn get_wallet_transactions_with_limit_internal(
        &self,
        wallet_address: &str,
        currency: &str,
        limit: usize,
        chain_id: Option<&str>,
    ) -> Result<Vec<ZerionTransaction>, ZerionError> {
        let start_time = std::time::Instant::now();
        let mut all_transactions = Vec::new();
        let mut page_num = 1u32;

        // Use provided chain_id or fallback to configured chain_ids
        let base_chain_filter = chain_id.unwrap_or(&self.chain_ids);

        // Final normalization before Zerion API call
        let normalized_chain = normalize_chain_for_zerion(base_chain_filter)
            .map_err(|e| ZerionError::InvalidChain(e))?;

        if base_chain_filter != normalized_chain {
            info!(
                "Final chain normalization at Zerion client (with limit): '{}' -> '{}'",
                base_chain_filter, normalized_chain
            );
        }

        let chain_filter = normalized_chain;

        let mut next_url = Some(format!(
            "{}/v1/wallets/{}/transactions/?currency={}&page[size]={}&filter[chain_ids]={}&filter[trash]={}&filter[operation_types]={}",
            self.base_url, wallet_address, currency, self.page_size, chain_filter, self.trash_filter, self.operation_types
        ));

        info!(
            "🔄 Starting limited transaction fetch for wallet: {} (limit: {})",
            wallet_address, limit
        );
        info!(
            "🎯 Filters: page_size={}, chain={}, trash={}, types={}",
            self.page_size, chain_filter, self.trash_filter, self.operation_types
        );

        while all_transactions.len() < limit {
            let Some(url) = next_url.take() else {
                info!(
                    "📄 No more pages available, stopping at {} transactions",
                    all_transactions.len()
                );
                break;
            };

            let page_start = std::time::Instant::now();
            let remaining_needed = limit - all_transactions.len();

            info!(
                "📄 Page {}: Fetching {} more transactions ({}/{})",
                page_num,
                remaining_needed,
                all_transactions.len(),
                limit
            );
            debug!("🌐 URL: {}", url);

            let response = self.client.get(&url).send().await?;

            if !response.status().is_success() {
                let status = response.status();
                let text = response.text().await.unwrap_or_default();

                // Check for rate limit (429)
                if status.as_u16() == 429 {
                    error!("⏱️  Rate limit hit on page {}", page_num);
                    return Err(ZerionError::RateLimit);
                }

                error!(
                    "❌ Zerion API error {} on page {}: {}",
                    status, page_num, text
                );
                return Err(ZerionError::Api {
                    message: format!("HTTP {}: {}", status, text),
                });
            }

            let response_text = response.text().await?;
            debug!(
                "📄 Page {}: Response size: {} bytes",
                page_num,
                response_text.len()
            );

            let zerion_response: ZerionResponse = match serde_json::from_str(&response_text) {
                Ok(response) => response,
                Err(e) => {
                    error!("❌ JSON parsing failed on page {}: {}", page_num, e);
                    error!(
                        "🔍 Response snippet: {}",
                        &response_text.chars().take(500).collect::<String>()
                    );
                    return Err(ZerionError::Json(e));
                }
            };

            if zerion_response.data.is_empty() {
                info!(
                    "📄 Page {}: No more transactions, stopping pagination",
                    page_num
                );
                break;
            }

            let available_count = zerion_response.data.len();
            let to_take = std::cmp::min(remaining_needed, available_count);
            let page_elapsed = page_start.elapsed();
            let has_next = zerion_response.links.next.is_some();

            all_transactions.extend(zerion_response.data.into_iter().take(to_take));

            info!(
                "📄 Page {}: Took {} of {} transactions in {}ms, has_next: {}",
                page_num,
                to_take,
                available_count,
                page_elapsed.as_millis(),
                has_next
            );

            let progress_percentage = (all_transactions.len() as f64 / limit as f64 * 100.0) as u32;
            info!(
                "🎯 Progress: {}/{} transactions ({}% complete)",
                all_transactions.len(),
                limit,
                progress_percentage
            );

            if all_transactions.len() >= limit {
                info!("🎯 Target limit of {} transactions reached", limit);
                break;
            }

            // Use the complete next URL provided by Zerion API
            next_url = zerion_response.links.next;
            if next_url.is_some() {
                debug!("🔗 Next URL available for page {}", page_num + 1);
            }

            page_num += 1;
        }

        let total_elapsed = start_time.elapsed();
        let avg_per_page = if page_num > 1 {
            total_elapsed.as_millis() / (page_num - 1) as u128
        } else {
            0
        };

        info!(
            "📊 Pagination Summary: {} pages, {} total transactions in {}ms",
            page_num - 1,
            all_transactions.len(),
            total_elapsed.as_millis()
        );
        info!(
            "⏱️ Performance: avg {}ms per page, {} transactions/second",
            avg_per_page,
            if total_elapsed.as_secs() > 0 {
                all_transactions.len() as u64 / total_elapsed.as_secs()
            } else {
                0
            }
        );

        Ok(all_transactions)
    }

    /// Get wallet transactions with time-range filtering (ignores transaction limits)
    /// Get wallet transactions with time range filter (with retry)
    /// When time_range is provided, fetches ALL transactions within that period
    /// When time_range is None, falls back to max_transactions limit behavior
    pub async fn get_wallet_transactions_with_time_range(
        &self,
        wallet_address: &str,
        currency: &str,
        time_range: Option<&str>,
        max_transactions: Option<usize>,
        chain_id: Option<&str>,
    ) -> Result<Vec<ZerionTransaction>, ZerionError> {
        let wallet_owned = wallet_address.to_string();
        let currency_owned = currency.to_string();
        let time_range_owned = time_range.map(|s| s.to_string());
        let chain_owned = chain_id.map(|s| s.to_string());

        retry_with_backoff(
            || self.get_wallet_transactions_with_time_range_internal(
                &wallet_owned,
                &currency_owned,
                time_range_owned.as_deref(),
                max_transactions,
                chain_owned.as_deref(),
            ),
            &get_zerion_retry_config(),
            classify_zerion_error,
        )
        .await
    }

    /// Get wallet transactions with time range filter - returns METADATA about fetch
    /// This version returns both transactions and metadata about why fetching stopped
    /// Useful for orchestrator to track which limits were hit
    /// Supports either relative time_range (e.g. "7d") OR custom date range (start_date/end_date in ISO 8601)
    pub async fn get_wallet_transactions_with_metadata(
        &self,
        wallet_address: &str,
        currency: &str,
        time_range: Option<&str>,
        max_transactions: Option<usize>,
        chain_id: Option<&str>,
        start_date: Option<&str>,
        end_date: Option<&str>,
    ) -> Result<(Vec<ZerionTransaction>, FetchMetadata), ZerionError> {
        let wallet_owned = wallet_address.to_string();
        let currency_owned = currency.to_string();
        let time_range_owned = time_range.map(|s| s.to_string());
        let chain_owned = chain_id.map(|s| s.to_string());
        let start_date_owned = start_date.map(|s| s.to_string());
        let end_date_owned = end_date.map(|s| s.to_string());

        retry_with_backoff(
            || self.get_wallet_transactions_with_metadata_internal(
                &wallet_owned,
                &currency_owned,
                time_range_owned.as_deref(),
                max_transactions,
                chain_owned.as_deref(),
                start_date_owned.as_deref(),
                end_date_owned.as_deref(),
            ),
            &get_zerion_retry_config(),
            classify_zerion_error,
        )
        .await
    }

    /// Internal implementation that returns metadata
    async fn get_wallet_transactions_with_metadata_internal(
        &self,
        wallet_address: &str,
        currency: &str,
        time_range: Option<&str>,
        max_transactions: Option<usize>,
        chain_id: Option<&str>,
        start_date: Option<&str>,
        end_date: Option<&str>,
    ) -> Result<(Vec<ZerionTransaction>, FetchMetadata), ZerionError> {
        // CUSTOM DATE MODE: start_date provided (end_date optional, defaults to now)
        // Mutually exclusive with time_range
        if let Some(start) = start_date {
            return self.get_wallet_transactions_custom_date_range(
                wallet_address,
                currency,
                start,
                end_date, // Can be None - will default to current time
                max_transactions,
                chain_id,
            ).await;
        }

        // HYBRID MODE: Both time_range AND max_transactions specified
        if let (Some(time_range), Some(max_tx)) = (time_range, max_transactions) {
            return self.get_wallet_transactions_hybrid(
                wallet_address,
                currency,
                time_range,
                max_tx,
                chain_id,
            ).await;
        }

        // For other modes, fetch transactions and construct metadata manually
        let transactions = self.get_wallet_transactions_with_time_range_internal(
            wallet_address,
            currency,
            time_range,
            max_transactions,
            chain_id,
        ).await?;

        // Construct metadata based on what parameters were provided
        let stopped_reason = match (time_range, max_transactions) {
            (Some(_), None) => StopReason::TimeRangeExhausted,
            (None, Some(_)) if transactions.len() >= max_transactions.unwrap() => StopReason::TransactionLimitReached,
            _ => StopReason::CompletedWithDefaults,
        };

        let metadata = FetchMetadata {
            transactions_fetched: transactions.len(),
            stopped_reason,
            time_range_requested: time_range.map(|s| s.to_string()),
            transaction_limit_requested: max_transactions,
        };

        Ok((transactions, metadata))
    }

    /// Internal implementation of get_wallet_transactions_with_time_range (without retry)
    async fn get_wallet_transactions_with_time_range_internal(
        &self,
        wallet_address: &str,
        currency: &str,
        time_range: Option<&str>,
        max_transactions: Option<usize>,
        chain_id: Option<&str>,
    ) -> Result<Vec<ZerionTransaction>, ZerionError> {
        // HYBRID MODE: Both time_range AND max_transactions specified
        if let (Some(time_range), Some(max_tx)) = (time_range, max_transactions) {
            let (transactions, _metadata) = self.get_wallet_transactions_hybrid(
                wallet_address,
                currency,
                time_range,
                max_tx,
                chain_id,
            ).await?;
            return Ok(transactions);
        }

        // TIME-ONLY MODE: Only time_range specified (fetch ALL in timeframe)
        if let Some(time_range) = time_range {
            return self.get_wallet_transactions_time_filtered(
                wallet_address,
                currency,
                time_range,
                chain_id,
            ).await;
        }

        // LIMIT-ONLY MODE: Only max_transactions specified
        if let Some(max_tx) = max_transactions {
            return self.get_wallet_transactions_with_limit(wallet_address, currency, max_tx, chain_id).await;
        }

        // DEFAULT MODE: No limits specified - enforce default limit of 1000 transactions
        // This prevents unlimited fetching when user doesn't specify parameters
        warn!("⚠️  No timeframe or limit specified, enforcing default limit of 1000 transactions");
        self.get_wallet_transactions_with_limit(
            wallet_address,
            currency,
            1000,  // Default from config: default_max_transactions = 1000
            chain_id,
        ).await
    }

    /// Get wallet transactions filtered by time range (fetches ALL transactions in period)
    async fn get_wallet_transactions_time_filtered(
        &self,
        wallet_address: &str,
        currency: &str,
        time_range: &str,
        chain_id: Option<&str>,
    ) -> Result<Vec<ZerionTransaction>, ZerionError> {
        use crate::time_utils::calculate_time_range;

        let start_time = std::time::Instant::now();
        let mut all_transactions = Vec::new();
        let mut page_num = 1u32;

        // Calculate time range timestamps
        let (min_mined_at, max_mined_at) = calculate_time_range(time_range)
            .map_err(|e| ZerionError::InvalidTimeRange(e.to_string()))?;

        // Use provided chain_id or fallback to configured chain_ids
        let base_chain_filter = chain_id.unwrap_or(&self.chain_ids);

        // Final normalization before Zerion API call
        let normalized_chain = normalize_chain_for_zerion(base_chain_filter)
            .map_err(|e| ZerionError::InvalidChain(e))?;

        if base_chain_filter != normalized_chain {
            info!(
                "Final chain normalization at Zerion client (time filtered): '{}' -> '{}'",
                base_chain_filter, normalized_chain
            );
        }

        let chain_filter = normalized_chain;

        // Build URL with time filters
        let mut next_url = Some(format!(
            "{}/v1/wallets/{}/transactions/?currency={}&page[size]={}&filter[chain_ids]={}&filter[trash]={}&filter[operation_types]={}&filter[min_mined_at]={}&filter[max_mined_at]={}",
            self.base_url, wallet_address, currency, self.page_size, chain_filter, self.trash_filter, self.operation_types, min_mined_at, max_mined_at
        ));

        info!(
            "🔄 Starting time-filtered transaction fetch for wallet: {} (time_range: {})",
            wallet_address, time_range
        );
        info!(
            "🎯 Time filters: {} to {} ({}ms to {}ms)",
            time_range, "now", min_mined_at, max_mined_at
        );
        info!(
            "🎯 Other filters: page_size={}, chain={}, trash={}, types={}",
            self.page_size, chain_filter, self.trash_filter, self.operation_types
        );

        // Fetch all pages (no transaction limit when using time filtering)
        while let Some(url) = next_url.take() {
            let page_start = std::time::Instant::now();

            info!("📄 Page {}: Fetching transactions in time range", page_num);
            debug!("🌐 URL: {}", url);

            let response = self.client.get(&url).send().await?;

            if !response.status().is_success() {
                let status = response.status();
                let text = response.text().await.unwrap_or_default();

                // Check for rate limit (429)
                if status.as_u16() == 429 {
                    error!("⏱️  Rate limit hit on page {}", page_num);
                    return Err(ZerionError::RateLimit);
                }

                error!(
                    "❌ Zerion API error {} on page {}: {}",
                    status, page_num, text
                );
                return Err(ZerionError::Api {
                    message: format!("HTTP {}: {}", status, text),
                });
            }

            let zerion_response: ZerionResponse = response.json().await?;
            let page_elapsed = page_start.elapsed();
            let has_next = zerion_response.links.next.is_some();

            info!(
                "📄 Page {}: Fetched {} transactions in {}ms, has_next: {}",
                page_num,
                zerion_response.data.len(),
                page_elapsed.as_millis(),
                has_next
            );

            if zerion_response.data.is_empty() {
                info!(
                    "📄 Page {}: No more transactions in time range, stopping pagination",
                    page_num
                );
                break;
            }

            all_transactions.extend(zerion_response.data);

            // Use the complete next URL provided by Zerion API
            next_url = zerion_response.links.next;
            if next_url.is_some() {
                debug!("🔗 Next URL available for page {}", page_num + 1);
            }

            page_num += 1;
        }

        let total_elapsed = start_time.elapsed();
        let avg_per_page = if page_num > 1 {
            total_elapsed.as_millis() / (page_num - 1) as u128
        } else {
            0
        };

        info!(
            "📊 Time-filtered fetch summary: {} pages, {} total transactions in {}ms",
            page_num - 1,
            all_transactions.len(),
            total_elapsed.as_millis()
        );
        info!(
            "⏱️ Performance: avg {}ms per page, {} transactions/second",
            avg_per_page,
            if total_elapsed.as_secs() > 0 {
                all_transactions.len() as u64 / total_elapsed.as_secs()
            } else {
                0
            }
        );

        Ok(all_transactions)
    }

    /// Get wallet transactions with HYBRID filtering (both time range AND transaction limit)
    /// Stops at whichever condition is met first
    /// Returns both transactions and metadata about why fetching stopped
    async fn get_wallet_transactions_hybrid(
        &self,
        wallet_address: &str,
        currency: &str,
        time_range: &str,
        max_transactions: usize,
        chain_id: Option<&str>,
    ) -> Result<(Vec<ZerionTransaction>, FetchMetadata), ZerionError> {
        use crate::time_utils::calculate_time_range;

        let start_time = std::time::Instant::now();
        let mut all_transactions = Vec::new();
        let mut page_num = 1u32;

        // Calculate time range timestamps
        let (min_mined_at, max_mined_at) = calculate_time_range(time_range)
            .map_err(|e| ZerionError::InvalidTimeRange(e.to_string()))?;

        // Use provided chain_id or fallback to configured chain_ids
        let base_chain_filter = chain_id.unwrap_or(&self.chain_ids);

        // Final normalization before Zerion API call
        let normalized_chain = normalize_chain_for_zerion(base_chain_filter)
            .map_err(|e| ZerionError::InvalidChain(e))?;

        if base_chain_filter != normalized_chain {
            info!(
                "Final chain normalization at Zerion client (hybrid): '{}' -> '{}'",
                base_chain_filter, normalized_chain
            );
        }

        let chain_filter = normalized_chain;

        // Build URL with time filters
        let mut next_url = Some(format!(
            "{}/v1/wallets/{}/transactions/?currency={}&page[size]={}&filter[chain_ids]={}&filter[trash]={}&filter[operation_types]={}&filter[min_mined_at]={}&filter[max_mined_at]={}",
            self.base_url, wallet_address, currency, self.page_size, chain_filter, self.trash_filter, self.operation_types, min_mined_at, max_mined_at
        ));

        info!(
            "🔄 Starting HYBRID transaction fetch for wallet: {} (time_range: {}, limit: {})",
            wallet_address, time_range, max_transactions
        );
        info!(
            "🎯 Time filters: {} to {} ({}ms to {}ms)",
            time_range, "now", min_mined_at, max_mined_at
        );
        info!(
            "🎯 Transaction limit: {} (will stop if reached before timeframe exhausted)",
            max_transactions
        );
        info!(
            "🎯 Other filters: page_size={}, chain={}, trash={}, types={}",
            self.page_size, chain_filter, self.trash_filter, self.operation_types
        );

        // Track whether we hit the transaction limit
        let mut limit_reached = false;
        let mut timeframe_exhausted = false;

        // Fetch pages until we hit limit OR run out of pages in timeframe
        while all_transactions.len() < max_transactions {
            let Some(url) = next_url.take() else {
                // No more pages available in the timeframe
                info!(
                    "📄 No more pages available in timeframe, stopping at {} transactions",
                    all_transactions.len()
                );
                timeframe_exhausted = true;
                break;
            };

            let page_start = std::time::Instant::now();
            let remaining_needed = max_transactions - all_transactions.len();

            info!(
                "📄 Page {}: Fetching up to {} more transactions ({}/{})",
                page_num,
                remaining_needed,
                all_transactions.len(),
                max_transactions
            );
            debug!("🌐 URL: {}", url);

            let response = self.client.get(&url).send().await?;

            if !response.status().is_success() {
                let status = response.status();
                let text = response.text().await.unwrap_or_default();

                // Check for rate limit (429)
                if status.as_u16() == 429 {
                    error!("⏱️  Rate limit hit on page {}", page_num);
                    return Err(ZerionError::RateLimit);
                }

                error!(
                    "❌ Zerion API error {} on page {}: {}",
                    status, page_num, text
                );
                return Err(ZerionError::Api {
                    message: format!("HTTP {}: {}", status, text),
                });
            }

            let response_text = response.text().await?;
            debug!(
                "📄 Page {}: Response size: {} bytes",
                page_num,
                response_text.len()
            );

            let zerion_response: ZerionResponse = match serde_json::from_str(&response_text) {
                Ok(response) => response,
                Err(e) => {
                    error!("❌ JSON parsing failed on page {}: {}", page_num, e);
                    error!(
                        "🔍 Response snippet: {}",
                        &response_text.chars().take(500).collect::<String>()
                    );
                    return Err(ZerionError::Json(e));
                }
            };

            if zerion_response.data.is_empty() {
                info!(
                    "📄 Page {}: No more transactions in timeframe, stopping pagination",
                    page_num
                );
                timeframe_exhausted = true;
                break;
            }

            let available_count = zerion_response.data.len();
            let to_take = std::cmp::min(remaining_needed, available_count);
            let page_elapsed = page_start.elapsed();
            let has_next = zerion_response.links.next.is_some();

            all_transactions.extend(zerion_response.data.into_iter().take(to_take));

            info!(
                "📄 Page {}: Took {} of {} transactions in {}ms, has_next: {}",
                page_num,
                to_take,
                available_count,
                page_elapsed.as_millis(),
                has_next
            );

            let progress_percentage = (all_transactions.len() as f64 / max_transactions as f64 * 100.0) as u32;
            info!(
                "🎯 Progress: {}/{} transactions ({}% of limit)",
                all_transactions.len(),
                max_transactions,
                progress_percentage
            );

            if all_transactions.len() >= max_transactions {
                info!("🎯 Transaction limit of {} reached", max_transactions);
                limit_reached = true;
                break;
            }

            // Use the complete next URL provided by Zerion API
            next_url = zerion_response.links.next;
            if next_url.is_none() && !timeframe_exhausted {
                timeframe_exhausted = true;
            }

            page_num += 1;
        }

        let total_elapsed = start_time.elapsed();
        let avg_per_page = if page_num > 1 {
            total_elapsed.as_millis() / (page_num - 1) as u128
        } else {
            0
        };

        // Determine why we stopped
        let stopped_reason = if limit_reached && timeframe_exhausted {
            StopReason::BothConditionsMet
        } else if limit_reached {
            StopReason::TransactionLimitReached
        } else if timeframe_exhausted {
            StopReason::TimeRangeExhausted
        } else {
            StopReason::NoMoreData
        };

        info!(
            "📊 Hybrid fetch summary: {} pages, {} total transactions in {}ms (reason: {:?})",
            page_num - 1,
            all_transactions.len(),
            total_elapsed.as_millis(),
            stopped_reason
        );
        info!(
            "⏱️ Performance: avg {}ms per page, {} transactions/second",
            avg_per_page,
            if total_elapsed.as_secs() > 0 {
                all_transactions.len() as u64 / total_elapsed.as_secs()
            } else {
                0
            }
        );

        let metadata = FetchMetadata {
            transactions_fetched: all_transactions.len(),
            stopped_reason,
            time_range_requested: Some(time_range.to_string()),
            transaction_limit_requested: Some(max_transactions),
        };

        Ok((all_transactions, metadata))
    }

    /// Get wallet transactions with CUSTOM DATE RANGE filtering (ISO 8601 start/end dates)
    /// Similar to hybrid mode but uses explicit date range instead of relative time
    /// Returns both transactions and metadata about why fetching stopped
    /// If end_date is None, uses current time as the end date
    async fn get_wallet_transactions_custom_date_range(
        &self,
        wallet_address: &str,
        currency: &str,
        start_date: &str,
        end_date: Option<&str>,
        max_transactions: Option<usize>,
        chain_id: Option<&str>,
    ) -> Result<(Vec<ZerionTransaction>, FetchMetadata), ZerionError> {
        use crate::time_utils::calculate_custom_time_range;

        let start_time = std::time::Instant::now();
        let mut all_transactions = Vec::new();
        let mut page_num = 1u32;

        // Calculate timestamps from ISO 8601 dates (end_date defaults to now if None)
        let (min_mined_at, max_mined_at) = calculate_custom_time_range(start_date, end_date)
            .map_err(|e| ZerionError::InvalidTimeRange(e.to_string()))?;

        // Use provided chain_id or fallback to configured chain_ids
        let base_chain_filter = chain_id.unwrap_or(&self.chain_ids);

        // Final normalization before Zerion API call
        let normalized_chain = normalize_chain_for_zerion(base_chain_filter)
            .map_err(|e| ZerionError::InvalidChain(e))?;

        if base_chain_filter != normalized_chain {
            info!(
                "Final chain normalization at Zerion client (custom date): '{}' -> '{}'",
                base_chain_filter, normalized_chain
            );
        }

        let chain_filter = normalized_chain;
        let effective_limit = max_transactions.unwrap_or(50000); // Default high limit for custom date

        // Build URL with time filters
        let mut next_url = Some(format!(
            "{}/v1/wallets/{}/transactions/?currency={}&page[size]={}&filter[chain_ids]={}&filter[trash]={}&filter[operation_types]={}&filter[min_mined_at]={}&filter[max_mined_at]={}",
            self.base_url, wallet_address, currency, self.page_size, chain_filter, self.trash_filter, self.operation_types, min_mined_at, max_mined_at
        ));

        let end_date_display = end_date.unwrap_or("now");
        info!(
            "🔄 Starting CUSTOM DATE RANGE transaction fetch for wallet: {} ({} to {})",
            wallet_address, start_date, end_date_display
        );
        info!(
            "🎯 Time filters: {} to {} ({}ms to {}ms)",
            start_date, end_date_display, min_mined_at, max_mined_at
        );
        if max_transactions.is_some() {
            info!("🎯 Transaction limit: {}", effective_limit);
        }
        info!(
            "🎯 Other filters: page_size={}, chain={}, trash={}, types={}",
            self.page_size, chain_filter, self.trash_filter, self.operation_types
        );

        // Track whether we hit the transaction limit
        let mut limit_reached = false;
        let mut timeframe_exhausted = false;

        // Fetch pages until we hit limit OR run out of pages in timeframe
        while all_transactions.len() < effective_limit {
            let Some(url) = next_url.take() else {
                // No more pages available in the timeframe
                info!(
                    "📄 No more pages available in custom date range, stopping at {} transactions",
                    all_transactions.len()
                );
                timeframe_exhausted = true;
                break;
            };

            let page_start = std::time::Instant::now();
            let remaining_needed = effective_limit - all_transactions.len();

            info!(
                "📄 Page {}: Fetching up to {} more transactions ({}/{})",
                page_num,
                remaining_needed,
                all_transactions.len(),
                effective_limit
            );
            debug!("🌐 URL: {}", url);

            let response = self.client.get(&url).send().await?;

            if !response.status().is_success() {
                let status = response.status();
                let text = response.text().await.unwrap_or_default();

                // Check for rate limit (429)
                if status.as_u16() == 429 {
                    error!("Rate limit hit on page {}", page_num);
                    return Err(ZerionError::RateLimit);
                }

                error!(
                    "Zerion API error {} on page {}: {}",
                    status, page_num, text
                );
                return Err(ZerionError::Api {
                    message: format!("HTTP {}: {}", status, text),
                });
            }

            let response_text = response.text().await?;
            debug!(
                "📄 Page {}: Response size: {} bytes",
                page_num,
                response_text.len()
            );

            let zerion_response: ZerionResponse = match serde_json::from_str(&response_text) {
                Ok(response) => response,
                Err(e) => {
                    error!("JSON parsing failed on page {}: {}", page_num, e);
                    error!(
                        "Response snippet: {}",
                        &response_text.chars().take(500).collect::<String>()
                    );
                    return Err(ZerionError::Json(e));
                }
            };

            if zerion_response.data.is_empty() {
                info!(
                    "📄 Page {}: No more transactions in custom date range, stopping pagination",
                    page_num
                );
                timeframe_exhausted = true;
                break;
            }

            let available_count = zerion_response.data.len();
            let to_take = std::cmp::min(remaining_needed, available_count);
            let page_elapsed = page_start.elapsed();
            let has_next = zerion_response.links.next.is_some();

            all_transactions.extend(zerion_response.data.into_iter().take(to_take));

            info!(
                "📄 Page {}: Took {} of {} transactions in {}ms, has_next: {}",
                page_num,
                to_take,
                available_count,
                page_elapsed.as_millis(),
                has_next
            );

            if all_transactions.len() >= effective_limit {
                info!("🎯 Transaction limit of {} reached", effective_limit);
                limit_reached = true;
                break;
            }

            // Use the complete next URL provided by Zerion API
            next_url = zerion_response.links.next;
            if next_url.is_none() && !timeframe_exhausted {
                timeframe_exhausted = true;
            }

            page_num += 1;
        }

        let total_elapsed = start_time.elapsed();
        let avg_per_page = if page_num > 1 {
            total_elapsed.as_millis() / (page_num - 1) as u128
        } else {
            0
        };

        // Determine why we stopped
        let stopped_reason = if limit_reached && timeframe_exhausted {
            StopReason::BothConditionsMet
        } else if limit_reached {
            StopReason::TransactionLimitReached
        } else if timeframe_exhausted {
            StopReason::TimeRangeExhausted
        } else {
            StopReason::NoMoreData
        };

        info!(
            "📊 Custom date range fetch summary: {} pages, {} total transactions in {}ms (reason: {:?})",
            page_num - 1,
            all_transactions.len(),
            total_elapsed.as_millis(),
            stopped_reason
        );
        info!(
            "Performance: avg {}ms per page, {} transactions/second",
            avg_per_page,
            if total_elapsed.as_secs() > 0 {
                all_transactions.len() as u64 / total_elapsed.as_secs()
            } else {
                0
            }
        );

        // Use the date range string for metadata instead of relative time
        let time_range_str = format!("{} to {}", start_date, end_date_display);
        let metadata = FetchMetadata {
            transactions_fetched: all_transactions.len(),
            stopped_reason,
            time_range_requested: Some(time_range_str),
            transaction_limit_requested: max_transactions,
        };

        Ok((all_transactions, metadata))
    }

    /// Check if a token address is a known stable currency
    fn is_stable_currency(token_address: &str) -> bool {
        STABLE_CURRENCIES.contains(&token_address)
    }

    /// Group transfers by act_id for trade pairing
    fn pair_trade_transfers<'a>(transfers: &'a [ZerionTransfer]) -> Vec<TradePair<'a>> {
        use std::collections::HashMap;

        debug!("📦 Pairing {} transfers", transfers.len());

        let mut pairs_map: HashMap<String, TradePair<'a>> = HashMap::new();

        for transfer in transfers {
            let act_id = transfer.act_id.clone();
            let pair = pairs_map.entry(act_id.clone()).or_insert(TradePair {
                in_transfers: Vec::new(),
                out_transfers: Vec::new(),
                act_id,
            });

            match transfer.direction.as_str() {
                "in" | "self" => pair.in_transfers.push(transfer),
                "out" => pair.out_transfers.push(transfer),
                _ => {}
            }
        }

        let pairs: Vec<TradePair<'a>> = pairs_map.into_values().collect();

        debug!("📦 Created {} trade pairs", pairs.len());
        for pair in &pairs {
            debug!(
                "  Pair (act_id: {}): {} IN, {} OUT",
                pair.act_id,
                pair.in_transfers.len(),
                pair.out_transfers.len()
            );
        }

        pairs
    }

    /// Convert a trade pair using implicit swap pricing
    /// Returns a vector of financial events (BUY for IN side, SELL for OUT side)
    /// Also populates multi_hop_contexts for transactions needing enrichment
    fn convert_trade_pair_to_events(
        &self,
        tx: &ZerionTransaction,
        trade_pair: &TradePair,
        wallet_address: &str,
        chain_id: &str,
        multi_hop_contexts: &mut HashMap<String, MultiHopSwapContext>,
    ) -> Vec<NewFinancialEvent> {
        debug!(
            "💱 Converting trade pair (act_id: {}) for tx {}",
            trade_pair.act_id, tx.attributes.hash
        );
        debug!(
            "  IN transfers: {}, OUT transfers: {}",
            trade_pair.in_transfers.len(),
            trade_pair.out_transfers.len()
        );

        let mut events = Vec::new();

        // === MULTI-HOP SWAP DETECTION ===
        // Count unique token addresses to detect multi-hop swaps (Token A → SOL → Token B)
        // When we have 3+ unique assets including a stable currency, it's a multi-hop swap
        // and we should NOT use implicit pricing (which would use fee amounts incorrectly)
        use std::collections::HashSet;
        let unique_assets: HashSet<String> = trade_pair.in_transfers.iter()
            .chain(trade_pair.out_transfers.iter())
            .filter_map(|t| {
                t.fungible_info.as_ref().and_then(|f| {
                    f.implementations.iter()
                        .find(|i| i.chain_id == chain_id)
                        .and_then(|i| i.address.as_ref())
                })
            })
            .cloned()
            .collect();

        // Check if any asset is a stable currency (SOL, USDC, etc.)
        let has_stable = unique_assets.iter().any(|addr| Self::is_stable_currency(addr));

        // Detect multi-hop swap: 3+ unique assets including stable currency
        // Example: Moon (out) + KICK (in) + SOL (out, fees) = 3 assets
        // In this case, use NET transfer analysis to exclude intermediary tokens
        if unique_assets.len() >= 3 && has_stable {
            info!(
                "🔄 Multi-hop swap detected in tx {}: {} unique assets with stable currency. \
                 Using NET transfer analysis to filter intermediaries.",
                tx.id, unique_assets.len()
            );

            // Calculate NET transfers per token (IN - OUT)
            use std::collections::HashMap;
            let mut net_transfers: HashMap<String, (Decimal, Option<f64>, bool)> = HashMap::new();
            // Map: token_address -> (net_quantity, total_value, is_net_positive)

            // Add IN transfers (positive)
            for transfer in &trade_pair.in_transfers {
                if let Some(fungible_info) = &transfer.fungible_info {
                    if let Some(impl_) = fungible_info.implementations.iter().find(|i| i.chain_id == chain_id) {
                        if let Some(address) = &impl_.address {
                            let amount = match Self::parse_decimal_with_precision_handling(&transfer.quantity.numeric) {
                                Ok(amt) => amt,
                                Err(_) => continue,
                            };

                            let entry = net_transfers.entry(address.clone()).or_insert((Decimal::ZERO, None, true));
                            entry.0 += amount;
                            if let Some(value) = transfer.value {
                                entry.1 = Some(entry.1.unwrap_or(0.0) + value);
                            }
                        }
                    }
                }
            }

            // Subtract OUT transfers (negative)
            for transfer in &trade_pair.out_transfers {
                if let Some(fungible_info) = &transfer.fungible_info {
                    if let Some(impl_) = fungible_info.implementations.iter().find(|i| i.chain_id == chain_id) {
                        if let Some(address) = &impl_.address {
                            let amount = match Self::parse_decimal_with_precision_handling(&transfer.quantity.numeric) {
                                Ok(amt) => amt,
                                Err(_) => continue,
                            };

                            let entry = net_transfers.entry(address.clone()).or_insert((Decimal::ZERO, None, false));
                            entry.0 -= amount;
                            if let Some(value) = transfer.value {
                                entry.1 = Some(entry.1.unwrap_or(0.0) - value);
                            }
                            entry.2 = entry.0 > Decimal::ZERO;
                        }
                    }
                }
            }

            // Filter: Only create events for tokens with significant NET transfers
            // Threshold: abs(net_quantity) > 0.001 OR abs(net_value) > $0.01
            let net_threshold_quantity = Decimal::new(1, 3); // 0.001
            let net_threshold_value = 0.01; // $0.01

            info!(
                "📊 Multi-hop swap analysis: {} unique tokens, filtering by net transfers (threshold: qty > {} or value > ${})",
                net_transfers.len(), net_threshold_quantity, net_threshold_value
            );

            // === FIX FOR MULTI-HOP SWAP INVESTED CALCULATION ===
            // For BUY events (net positive transfers), we need to track what was actually SPENT (OUT-side)
            // to correctly calculate total_invested_usd (not the market value of what was received)
            //
            // Collect all OUT-side (negative net) tokens - these are what the user spent
            let out_side_tokens: Vec<(String, Decimal, Option<f64>)> = net_transfers.iter()
                .filter_map(|(addr, (qty, value, _))| {
                    if *qty < Decimal::ZERO {
                        // Negative net = spent/sold
                        Some((addr.clone(), qty.abs(), *value))
                    } else {
                        None
                    }
                })
                .collect();

            // Calculate total OUT-side USD value (sum of all tokens spent)
            let total_out_usd_value: f64 = out_side_tokens.iter()
                .filter_map(|(_, _, value)| *value)
                .sum();

            // Collect token symbols for OUT-side (for logging)
            let out_token_symbols: Vec<String> = out_side_tokens.iter()
                .filter_map(|(addr, _, _)| {
                    trade_pair.out_transfers.iter()
                        .find_map(|t| {
                            t.fungible_info.as_ref().and_then(|f| {
                                f.implementations.iter()
                                    .find(|i| i.chain_id == chain_id)
                                    .and_then(|i| i.address.as_ref())
                                    .filter(|a| *a == addr)
                                    .map(|_| f.symbol.clone())
                            })
                        })
                })
                .collect();

            if !out_side_tokens.is_empty() && total_out_usd_value > 0.0 {
                info!(
                    "💸 Multi-hop OUT-side: {} tokens spent, total value ${:.4} (tokens: {:?})",
                    out_side_tokens.len(),
                    total_out_usd_value,
                    out_token_symbols
                );
            }
            // === END FIX ===

            for (token_addr, (net_qty, net_value, is_positive)) in &net_transfers {
                let abs_net_qty = net_qty.abs();
                let abs_net_value = net_value.unwrap_or(0.0).abs();

                if abs_net_qty > net_threshold_quantity || abs_net_value > net_threshold_value {
                    // Significant net transfer - this is a real buy or sell
                    info!(
                        "  ✅ Including token {}: net_qty = {}, net_value = ${:.4} ({})",
                        &token_addr[..8.min(token_addr.len())],
                        net_qty,
                        net_value.unwrap_or(0.0),
                        if *is_positive { "BUY" } else { "SELL" }
                    );

                    // Find the corresponding transfer to create event
                    let relevant_transfers: Vec<&ZerionTransfer> = if *is_positive {
                        trade_pair.in_transfers.iter()
                            .copied()
                            .filter(|t| {
                                t.fungible_info.as_ref().and_then(|f| {
                                    f.implementations.iter()
                                        .find(|i| i.chain_id == chain_id)
                                        .and_then(|i| i.address.as_ref())
                                }).map(|addr| addr == token_addr).unwrap_or(false)
                            })
                            .collect()
                    } else {
                        trade_pair.out_transfers.iter()
                            .copied()
                            .filter(|t| {
                                t.fungible_info.as_ref().and_then(|f| {
                                    f.implementations.iter()
                                        .find(|i| i.chain_id == chain_id)
                                        .and_then(|i| i.address.as_ref())
                                }).map(|addr| addr == token_addr).unwrap_or(false)
                            })
                            .collect()
                    };

                    // Create event from the first matching transfer
                    if let Some(transfer) = relevant_transfers.first() {
                        // === FIX: For BUY events, pass swap_input info (what was spent) ===
                        if *is_positive && !out_side_tokens.is_empty() && total_out_usd_value > 0.0 {
                            // This is a BUY - use OUT-side as swap input (what user spent)
                            // For simplicity, we'll use a summary format for multi-token spends
                            let swap_input_token = if out_token_symbols.len() == 1 {
                                Some(out_token_symbols[0].clone())
                            } else {
                                Some(format!("Multi-token ({})", out_token_symbols.join("+")))
                            };

                            let swap_input_quantity = if out_side_tokens.len() == 1 {
                                Some(out_side_tokens[0].1)
                            } else {
                                None // Multiple tokens, can't meaningfully represent as single quantity
                            };

                            let swap_input_usd_value = Some(Decimal::from_f64_retain(total_out_usd_value).unwrap_or(Decimal::ZERO));

                            info!(
                                "  💰 BUY event swap_input: {} (${:.4})",
                                swap_input_token.as_ref().unwrap_or(&"unknown".to_string()),
                                total_out_usd_value
                            );

                            if let Some(event) = self.convert_transfer_to_event_with_swap_info(
                                tx, transfer, wallet_address, chain_id,
                                swap_input_token, swap_input_quantity, swap_input_usd_value
                            ) {
                                events.push(event);
                            }
                        } else {
                            // SELL event or BUY without OUT-side value - use standard conversion
                            //
                            // === MULTI-HOP CONTEXT TRACKING ===
                            // If this is a BUY event in a multi-hop swap, but we couldn't populate swap_input
                            // (because total_out_usd_value == 0), we need to store context for enrichment.
                            // This happens when BOTH the bought token AND the spent tokens need BirdEye enrichment.
                            if *is_positive && !out_side_tokens.is_empty() {
                                // This is a BUY without OUT-side USD value - store multi-hop context
                                // Create transfer summaries for ALL transfers in this trade pair
                                let all_transfer_summaries: Vec<TransferSummary> = trade_pair.in_transfers.iter()
                                    .chain(trade_pair.out_transfers.iter())
                                    .filter_map(|t| {
                                        let fungible_info = t.fungible_info.as_ref()?;
                                        let impl_ = fungible_info.implementations.iter()
                                            .find(|i| i.chain_id == chain_id)?;
                                        let token_address = impl_.address.as_ref()?.clone();
                                        let quantity = Self::parse_decimal_with_precision_handling(&t.quantity.numeric).ok()?;

                                        Some(TransferSummary {
                                            token_address,
                                            token_symbol: fungible_info.symbol.clone(),
                                            direction: t.direction.clone(),
                                            quantity,
                                            usd_value: t.value,
                                        })
                                    })
                                    .collect();

                                // Store context for multihop swap (3+ unique assets)
                                if !all_transfer_summaries.is_empty() {
                                    let context = MultiHopSwapContext {
                                        tx_hash: tx.attributes.hash.clone(),
                                        tx_id: tx.id.clone(),
                                        timestamp: tx.attributes.mined_at,
                                        chain_id: chain_id.to_string(),
                                        all_transfers: all_transfer_summaries,
                                    };

                                    multi_hop_contexts.insert(tx.attributes.hash.clone(), context);

                                    info!(
                                        "🔄 Stored multi-hop context for tx {} ({} transfers, {} unique tokens)",
                                        tx.attributes.hash,
                                        trade_pair.in_transfers.len() + trade_pair.out_transfers.len(),
                                        unique_assets.len()
                                    );
                                }
                            }
                            // === END MULTI-HOP CONTEXT TRACKING ===

                            if let Some(event) = self.convert_transfer_to_event(tx, transfer, wallet_address, chain_id) {
                                events.push(event);
                            }
                        }
                    }
                } else {
                    // Negligible net transfer - likely an intermediary (routing fee, etc.)
                    info!(
                        "  ⏭️  Filtering intermediary token {}: net_qty = {}, net_value = ${:.4} (below threshold)",
                        &token_addr[..8.min(token_addr.len())],
                        net_qty,
                        net_value.unwrap_or(0.0)
                    );
                }
            }

            info!(
                "✅ Multi-hop swap processing complete: {} events created from {} tokens (filtered {} intermediaries)",
                events.len(),
                net_transfers.len(),
                net_transfers.len() - events.len()
            );

            return events;
        }
        // === END MULTI-HOP SWAP DETECTION ===

        // Skip if missing either side
        if trade_pair.in_transfers.is_empty() || trade_pair.out_transfers.is_empty() {
            warn!(
                "Skipping incomplete trade pair in tx {}: {} IN transfers, {} OUT transfers",
                tx.id,
                trade_pair.in_transfers.len(),
                trade_pair.out_transfers.len()
            );
            return events;
        }

        // Find stable currency side (SOL, USDC, etc.) - this will have the reliable price
        // IMPORTANT: Sum ALL stable currency transfers, not just the first one!
        let mut stable_side_total_value: Option<f64> = None;
        let mut stable_transfers_count = 0usize;
        let mut volatile_transfers: Vec<&ZerionTransfer> = Vec::new();
        let mut stable_is_out = false;

        // Check OUT transfers for stable currency and SUM all their values
        let stable_out_total: f64 = trade_pair.out_transfers.iter()
            .filter_map(|transfer| {
                transfer.fungible_info.as_ref().and_then(|fungible_info| {
                    fungible_info.implementations.iter()
                        .find(|impl_| impl_.chain_id == chain_id)
                        .and_then(|impl_| impl_.address.as_ref())
                        .filter(|addr| Self::is_stable_currency(addr))
                        .and_then(|_| {
                            stable_transfers_count += 1;
                            transfer.value
                        })
                })
            })
            .sum();

        if stable_out_total > 0.0 && stable_transfers_count > 0 {
            stable_side_total_value = Some(stable_out_total);
            stable_is_out = true;
            // ALL IN transfers are volatile side
            volatile_transfers = trade_pair.in_transfers.clone();

            info!(
                "Found {} stable currency OUT transfers totaling ${:.4} in tx {} (act_id: {})",
                stable_transfers_count, stable_out_total, tx.id, trade_pair.act_id
            );
        } else {
            // Check IN transfers for stable currency and SUM all their values
            stable_transfers_count = 0;
            let stable_in_total: f64 = trade_pair.in_transfers.iter()
                .filter_map(|transfer| {
                    transfer.fungible_info.as_ref().and_then(|fungible_info| {
                        fungible_info.implementations.iter()
                            .find(|impl_| impl_.chain_id == chain_id)
                            .and_then(|impl_| impl_.address.as_ref())
                            .filter(|addr| Self::is_stable_currency(addr))
                            .and_then(|_| {
                                stable_transfers_count += 1;
                                transfer.value
                            })
                    })
                })
                .sum();

            if stable_in_total > 0.0 && stable_transfers_count > 0 {
                stable_side_total_value = Some(stable_in_total);
                stable_is_out = false;
                // ALL OUT transfers are volatile side
                volatile_transfers = trade_pair.out_transfers.clone();

                info!(
                    "Found {} stable currency IN transfers totaling ${:.4} in tx {} (act_id: {})",
                    stable_transfers_count, stable_in_total, tx.id, trade_pair.act_id
                );
            }
        }

        // === CRITICAL BUG FIX: Validate trade pair integrity ===
        // Before using implicit pricing, ensure all volatile transfers have the SAME direction.
        // Mixed directions (e.g., one "in" and one "out") indicate the trade pair incorrectly
        // grouped transfers from DIFFERENT blockchain transactions.
        // This causes events from SELL transactions to be labeled as BUY (and vice versa).
        if !volatile_transfers.is_empty() {
            use std::collections::HashSet;
            let volatile_directions: HashSet<&String> = volatile_transfers.iter()
                .map(|t| &t.direction)
                .collect();

            if volatile_directions.len() > 1 {
                warn!(
                    "⚠️  MIXED DIRECTIONS in trade pair for tx {} (act_id: {}): {:?}. \
                     This indicates transfers from DIFFERENT blockchain transactions were grouped together. \
                     Skipping implicit pricing and using standard conversion to avoid mis-labeling events.",
                    tx.id, trade_pair.act_id, volatile_directions
                );

                // Fall back to standard conversion - process each transfer independently
                for transfer in trade_pair.in_transfers.iter().chain(trade_pair.out_transfers.iter()) {
                    if let Some(event) = self.convert_transfer_to_event(tx, transfer, wallet_address, chain_id) {
                        events.push(event);
                    }
                }

                return events;
            }
        }
        // === END BUG FIX ===

        // If we found a stable side, use implicit pricing for ALL volatile transfers
        // BUT ONLY if there's exactly ONE volatile transfer (otherwise we'd multiply the value)
        if let Some(stable_total_value) = stable_side_total_value {
            if volatile_transfers.len() == 1 {
                // Safe to use implicit pricing with single volatile transfer
                info!(
                    "💱 Using implicit swap pricing for tx {} (act_id: {}): stable side TOTAL value = ${:.4} (from {} transfers), 1 volatile transfer",
                    tx.id, trade_pair.act_id, stable_total_value, stable_transfers_count
                );

                // Process the single volatile transfer with calculated implicit price
                if let Some(volatile_xfer) = volatile_transfers.first() {
                    if let Some(event) = self.convert_transfer_with_implicit_price(
                        tx,
                        volatile_xfer,
                        wallet_address,
                        chain_id,
                        stable_total_value,  // Use the TOTAL value, not just first transfer
                    ) {
                        events.push(event);
                    }
                }

                // Process ALL stable side transfers with Zerion's prices (they're reliable)
                let stable_side_transfers = if stable_is_out {
                    &trade_pair.out_transfers
                } else {
                    &trade_pair.in_transfers
                };

                for transfer in stable_side_transfers.iter() {
                    // Only process stable currency transfers
                    let is_stable = transfer.fungible_info.as_ref()
                        .and_then(|f| f.implementations.iter()
                            .find(|i| i.chain_id == chain_id)
                            .and_then(|i| i.address.as_ref()))
                        .map(|addr| Self::is_stable_currency(addr))
                        .unwrap_or(false);

                    if is_stable {
                        if let Some(event) = self.convert_transfer_to_event(tx, transfer, wallet_address, chain_id) {
                            events.push(event);
                        }
                    }
                }

                info!(
                    "✅ Implicit pricing complete: {} events created (1 volatile + {} stable)",
                    events.len(),
                    stable_transfers_count
                );
            } else {
                // Multiple volatile transfers - DON'T use implicit pricing!
                // Using implicit pricing with multiple transfers would give each the FULL stable value,
                // multiplying the investment (e.g., 3 transfers * $800 = $2,400 instead of $800)
                warn!(
                    "⚠️  Found {} volatile transfers in tx {} (act_id: {}) - SKIPPING implicit pricing to avoid value multiplication. Using standard conversion instead.",
                    volatile_transfers.len(),
                    tx.id,
                    trade_pair.act_id
                );

                // Process all transfers normally (using Zerion's prices)
                for transfer in trade_pair.in_transfers.iter().chain(trade_pair.out_transfers.iter()) {
                    if let Some(event) = self.convert_transfer_to_event(tx, transfer, wallet_address, chain_id) {
                        events.push(event);
                    }
                }

                info!(
                    "✅ Standard conversion complete: {} events created from {} total transfers",
                    events.len(),
                    trade_pair.in_transfers.len() + trade_pair.out_transfers.len()
                );
            }
        } else {
            // No stable currency found, fall back to regular conversion
            warn!(
                "No stable currency found in trade pair for tx {} (act_id: {}), using standard conversion",
                tx.id, trade_pair.act_id
            );

            // Process all transfers normally
            for transfer in trade_pair.in_transfers.iter().chain(trade_pair.out_transfers.iter()) {
                if let Some(event) = self.convert_transfer_to_event(tx, transfer, wallet_address, chain_id) {
                    events.push(event);
                }
            }
        }

        // Final debug output before returning
        debug!(
            "  ✅ Created {} events from this trade pair (act_id: {})",
            events.len(),
            trade_pair.act_id
        );
        for (i, event) in events.iter().enumerate() {
            let event_type = if event.event_type == NewEventType::Buy {
                "BUY"
            } else {
                "SELL"
            };
            debug!(
                "    Event #{}: {} {} {} @ ${:.10} = ${:.2} (tx: {})",
                i + 1,
                event_type,
                event.quantity,
                event.token_symbol,
                event.usd_price_per_token,
                event.usd_value,
                &event.transaction_hash[..8.min(event.transaction_hash.len())]
            );
        }

        events
    }

    /// Convert a transfer using an implicit price calculated from the swap
    fn convert_transfer_with_implicit_price(
        &self,
        tx: &ZerionTransaction,
        transfer: &ZerionTransfer,
        wallet_address: &str,
        chain_id: &str,
        stable_side_value_usd: f64,
    ) -> Option<NewFinancialEvent> {
        let fungible_info = transfer.fungible_info.as_ref()?;

        let amount = match Self::parse_decimal_with_precision_handling(&transfer.quantity.numeric) {
            Ok(amt) => amt,
            Err(e) => {
                warn!(
                    "Failed to parse amount '{}' for implicit pricing: {}",
                    transfer.quantity.numeric, e
                );
                return None;
            }
        };

        // Calculate implicit price: stable_value / quantity
        let quantity_f64 = amount.to_f64().unwrap_or(0.0);
        if quantity_f64 == 0.0 {
            warn!("Cannot calculate implicit price: zero quantity for {}", fungible_info.symbol);
            return None;
        }

        let implicit_price = stable_side_value_usd / quantity_f64;

        info!(
            "🔄 Calculated implicit price for {}: ${:.10} per token (from swap value ${:.2} / quantity {})",
            fungible_info.symbol, implicit_price, stable_side_value_usd, amount
        );

        // Determine event type
        let event_type = match transfer.direction.as_str() {
            "in" | "self" => NewEventType::Buy,
            "out" => NewEventType::Sell,
            _ => {
                warn!("Unknown direction in implicit pricing: {}", transfer.direction);
                return None;
            }
        };

        // Extract token address
        let mint_address = fungible_info
            .implementations
            .iter()
            .find(|impl_| impl_.chain_id == chain_id)
            .and_then(|impl_| impl_.address.as_ref())?;

        Some(NewFinancialEvent {
            wallet_address: wallet_address.to_string(),
            token_address: mint_address.clone(),
            token_symbol: fungible_info.symbol.clone(),
            chain_id: chain_id.to_string(),
            event_type,
            quantity: amount,
            usd_price_per_token: Decimal::from_f64_retain(implicit_price).unwrap_or(Decimal::ZERO),
            usd_value: Decimal::from_f64_retain(stable_side_value_usd).unwrap_or(Decimal::ZERO),
            swap_input_token: None,
            swap_input_quantity: None,
            swap_input_usd_value: None,
            swap_output_token: None,
            swap_output_quantity: None,
            swap_output_usd_value: None,
            timestamp: tx.attributes.mined_at,
            transaction_hash: tx.attributes.hash.clone(),
            original_operation_type: Some(tx.attributes.operation_type.clone()),
        })
    }

    /// Parse a decimal string with robust precision handling.
    /// Truncates excessive decimal places to fit within Decimal's 28-digit limit.
    fn parse_decimal_with_precision_handling(numeric_str: &str) -> Result<Decimal, String> {
        // First try exact parsing
        if let Ok(decimal) = Decimal::from_str_exact(numeric_str) {
            return Ok(decimal);
        }

        // If exact parsing fails, try regular parsing (allows some precision loss)
        if let Ok(decimal) = Decimal::from_str(numeric_str) {
            debug!("🔧 Truncated precision for amount: {} -> {}", numeric_str, decimal);
            return Ok(decimal);
        }

        // If both fail, try to manually truncate excessive decimal places
        if let Some(dot_pos) = numeric_str.find('.') {
            let integer_part = &numeric_str[..dot_pos];
            let decimal_part = &numeric_str[dot_pos + 1..];

            // Rust Decimal supports up to 28 decimal places, so truncate if needed
            let truncated_decimal_part = if decimal_part.len() > 28 {
                warn!("⚠️  Truncating excessive decimal precision: {} decimal places -> 28", decimal_part.len());
                &decimal_part[..28]
            } else {
                decimal_part
            };

            let truncated_str = format!("{}.{}", integer_part, truncated_decimal_part);

            if let Ok(decimal) = Decimal::from_str(&truncated_str) {
                debug!("🔧 Successfully parsed after truncation: {} -> {}", numeric_str, decimal);
                return Ok(decimal);
            }
        }

        // If all else fails, try parsing as f64 and converting
        if let Ok(float_val) = numeric_str.parse::<f64>() {
            if let Ok(decimal) = Decimal::try_from(float_val) {
                warn!("⚠️  Parsed via f64 conversion (precision loss): {} -> {}", numeric_str, decimal);
                return Ok(decimal);
            }
        }

        Err(format!("Unable to parse '{}' as Decimal with any method", numeric_str))
    }

    /// Detect Add Liquidity operations misclassified as "trade" by Zerion API
    ///
    /// Pattern:
    /// - operation_type == "trade"
    /// - sent_to == "" (empty string - indicates contract interaction)
    /// - ALL transfers have direction == "out"
    /// - ALL transfers have the same recipient address
    /// - 2+ different token symbols being sent
    fn is_misclassified_add_liquidity(tx: &ZerionTransaction) -> bool {
        // Check: operation_type == "trade" && sent_to is empty
        if tx.attributes.operation_type != "trade" || !tx.attributes.sent_to.is_empty() {
            return false;
        }

        let transfers = &tx.attributes.transfers;

        // Need at least 2 transfers for add liquidity
        if transfers.len() < 2 {
            return false;
        }

        // Check: ALL transfers are "out" direction
        let all_out = transfers.iter().all(|t| t.direction == "out");
        if !all_out {
            return false;
        }

        // Check: All transfers go to same recipient
        let first_recipient = &transfers[0].recipient;
        if first_recipient.is_empty() {
            return false;
        }
        let same_recipient = transfers.iter().all(|t| &t.recipient == first_recipient);
        if !same_recipient {
            return false;
        }

        // Check: 2+ different token symbols
        let symbols: std::collections::HashSet<_> = transfers
            .iter()
            .filter_map(|t| t.fungible_info.as_ref().map(|f| f.symbol.as_str()))
            .collect();

        if symbols.len() >= 2 {
            info!(
                "H1 (Add Liquidity - Trade): Caught tx {} | Hash: {} | Transfers: {} | Tokens: {:?} | Original type: {}",
                tx.id,
                tx.attributes.hash,
                transfers.len(),
                symbols,
                tx.attributes.operation_type
            );
            return true;
        }
        false
    }

    /// Detect ADD LIQUIDITY operations classified as "send" by Zerion API
    ///
    /// Pattern:
    /// - operation_type == "send"
    /// - 2+ transfers (add liquidity involves sending multiple assets to LP)
    /// - All transfers are "out" direction
    /// - 2+ different token symbols
    /// - Must have SOL/WSOL
    /// - SOL amount is tiny (< 0.001) - indicates fee/dust, not primary transfer
    /// Note: Zerion classifies ADD LIQUIDITY as "send" (sending tokens to LP pool)
    fn is_add_liquidity_send(tx: &ZerionTransaction) -> bool {
        // Must be "send" operation
        if tx.attributes.operation_type != "send" {
            return false;
        }

        let transfers = &tx.attributes.transfers;

        // Must have 2+ transfers (liquidity removal involves multiple assets)
        if transfers.len() < 2 {
            return false;
        }

        // All must be "out" direction
        if !transfers.iter().all(|t| t.direction == "out") {
            return false;
        }

        // Must involve 2+ different tokens
        let symbols: std::collections::HashSet<_> = transfers
            .iter()
            .filter_map(|t| t.fungible_info.as_ref().map(|f| f.symbol.as_str()))
            .collect();

        if symbols.len() < 2 {
            return false;
        }

        // Must have SOL/WSOL
        let has_sol = symbols.contains("SOL") || symbols.contains("WSOL");
        if !has_sol {
            return false;
        }

        // SOL must be tiny amount (< 0.001) - indicates fee/dust, not real transfer
        let has_tiny_sol = transfers.iter().any(|t| {
            let is_sol = t
                .fungible_info
                .as_ref()
                .map(|info| info.symbol == "SOL" || info.symbol == "WSOL")
                .unwrap_or(false);

            let quantity = t.quantity.float;

            is_sol && quantity < 0.001
        });

        if has_tiny_sol {
            info!(
                "H2 (Add Liquidity - Send): Caught tx {} | Hash: {} | Transfers: {} | Tokens: {:?} | Original type: {}",
                tx.id,
                tx.attributes.hash,
                transfers.len(),
                symbols,
                tx.attributes.operation_type
            );
        }

        has_tiny_sol
    }

    /// Detect REMOVE LIQUIDITY operations classified as "receive" by Zerion API
    ///
    /// Pattern:
    /// - operation_type == "receive"
    /// - Exactly 2 transfers
    /// - Both transfers are "in" direction (receiving both pool tokens back from LP)
    /// - 2 different token symbols (e.g., ORE+USDC, SOL+TOKEN, etc.)
    /// Note: Zerion classifies REMOVE LIQUIDITY as "receive" when you get pool tokens back
    fn is_remove_liquidity_receive(tx: &ZerionTransaction) -> bool {
        // Must be "receive" operation
        if tx.attributes.operation_type != "receive" {
            return false;
        }

        let transfers = &tx.attributes.transfers;

        // Must have exactly 2 transfers
        if transfers.len() != 2 {
            return false;
        }

        // Both must be "in" direction
        if !transfers.iter().all(|t| t.direction == "in") {
            return false;
        }

        // Must involve 2 different tokens (any pair, not just SOL-based)
        let symbols: std::collections::HashSet<_> = transfers
            .iter()
            .filter_map(|t| t.fungible_info.as_ref().map(|f| f.symbol.as_str()))
            .collect();

        // Return true if we have exactly 2 different tokens
        if symbols.len() == 2 {
            info!(
                "H3 (Remove Liquidity - Receive): Caught tx {} | Hash: {} | Transfers: {} | Tokens: {:?} | Original type: {}",
                tx.id,
                tx.attributes.hash,
                transfers.len(),
                symbols,
                tx.attributes.operation_type
            );
            return true;
        }
        false
    }

    /// Detect Liquidity operations (add/remove) misclassified as "trade" by Zerion API
    ///
    /// Pattern:
    /// - operation_type == "trade"
    /// - One side has tiny SOL amount (< 0.01) indicating dust/fees, not a real trade
    /// - Exactly 2 transfers with opposite directions (one in, one out)
    /// - Sender of "in" transfer == Recipient of "out" transfer (same pool/market address)
    /// - This indicates pool interaction (withdrawing/adding liquidity), not a legitimate DEX trade
    ///
    /// STRUCTURAL PATTERN: Liquidity operations involve large token amounts (pool position)
    /// and tiny SOL amounts (just fees/dust). Real DEX swaps have meaningful amounts on both sides.
    /// This pattern doesn't rely on null/missing fields, which can occur in legitimate transactions.
    fn is_liquidity_operation_trade(tx: &ZerionTransaction) -> bool {
        // Must be "trade" operation
        if tx.attributes.operation_type != "trade" {
            return false;
        }

        let transfers = &tx.attributes.transfers;

        // Must have exactly 2 transfers
        if transfers.len() != 2 {
            return false;
        }

        // Must have opposite directions (one in, one out)
        let has_in = transfers.iter().any(|t| t.direction == "in");
        let has_out = transfers.iter().any(|t| t.direction == "out");
        if !has_in || !has_out {
            return false;
        }

        // Check if one transfer is SOL/WSOL with a tiny amount (< 0.001 SOL)
        // Liquidity operations have dust/fee amounts (< 0.0001), real trades have meaningful amounts (> 0.1)
        // Threshold of 0.001 provides safe margin between dust and real trade amounts
        let has_tiny_sol = transfers.iter().any(|t| {
            // Check if fungible_info exists and is SOL/WSOL
            let is_sol = t
                .fungible_info
                .as_ref()
                .map(|info| info.symbol == "SOL" || info.symbol == "WSOL")
                .unwrap_or(false);

            let quantity = t.quantity.float;

            is_sol && quantity < 0.001 // Threshold: < 0.001 SOL = dust/fee amount
        });

        if !has_tiny_sol {
            return false; // Has meaningful SOL amount = real trade
        }

        // Find the in and out transfers
        let in_transfer = transfers.iter().find(|t| t.direction == "in");
        let out_transfer = transfers.iter().find(|t| t.direction == "out");

        if let (Some(in_tx), Some(out_tx)) = (in_transfer, out_transfer) {
            // Check if sender of "in" equals recipient of "out"
            // This indicates pool interaction (liquidity add/remove), not a trade
            let is_match = !in_tx.sender.is_empty() && in_tx.sender == out_tx.recipient;

            if is_match {
                info!(
                    "H4 (Liquidity Op - Trade, Same Counterparty): Caught tx {} | Hash: {} | Transfers: {} | Original type: {}",
                    tx.id,
                    tx.attributes.hash,
                    transfers.len(),
                    tx.attributes.operation_type
                );
            }

            is_match
        } else {
            false
        }
    }

    /// **Heuristic 5: Detect liquidity operations with different counterparties**
    ///
    /// Targets liquidity operations (any protocol: ORE, Meteora, Raydium, etc.) where:
    /// - Liquidity comes FROM a pool address (IN sender)
    /// - Fee/dust goes TO a different fee recipient address (OUT recipient)
    ///
    /// **Pure Structural Pattern (no hardcoded addresses):**
    /// - operation_type == "trade" (Zerion misclassifies these as trades)
    /// - 2-3 transfers
    /// - Has tiny SOL (< 0.001) indicating fee/dust, not real trade value
    /// - **IN sender ≠ OUT recipient** (DIFFERENT counterparties)
    ///
    /// **Why this works generically:**
    /// Real DEX trades (Jupiter, Raydium swaps) have SAME counterparty (router address)
    /// Liquidity ops have DIFFERENT addresses (pool source vs fee/dust recipient)
    ///
    /// **Safety guarantees (validated against data):**
    /// - Jupiter trades: SAME counterparty + meaningful SOL → NOT filtered ✓
    /// - ORE/KIND valid swaps: SAME counterparty OR no tiny SOL → NOT filtered ✓
    /// - KIND liquidity ops: Already caught by Heuristic 4 (same counterparty) ✓
    /// - ORE liquidity ops: DIFFERENT counterparty + tiny SOL → FILTERED ✓
    fn is_different_counterparty_liquidity(tx: &ZerionTransaction) -> bool {
        // Must be "trade" operation
        if tx.attributes.operation_type != "trade" {
            return false;
        }

        let transfers = &tx.attributes.transfers;

        // Must have 2-3 transfers
        if transfers.len() < 2 || transfers.len() > 3 {
            return false;
        }

        // Must have at least one IN and one OUT
        let has_in = transfers.iter().any(|t| t.direction == "in");
        let has_out = transfers.iter().any(|t| t.direction == "out");
        if !has_in || !has_out {
            return false;
        }

        // Must have tiny SOL (< 0.001) - this is the key differentiator
        // Real trades have meaningful SOL amounts (> 1.0)
        // Liquidity ops have dust/fee amounts (< 0.001)
        let has_tiny_sol = transfers.iter().any(|t| {
            let is_sol = t
                .fungible_info
                .as_ref()
                .map(|info| info.symbol == "SOL" || info.symbol == "WSOL")
                .unwrap_or(false);

            let quantity = t.quantity.float;

            is_sol && quantity < 0.001
        });

        if !has_tiny_sol {
            return false; // No tiny SOL = real trade
        }

        // Get all unique IN senders and OUT recipients
        let in_senders: HashSet<&str> = transfers
            .iter()
            .filter(|t| t.direction == "in")
            .map(|t| t.sender.as_str())
            .collect();

        let out_recipients: HashSet<&str> = transfers
            .iter()
            .filter(|t| t.direction == "out")
            .map(|t| t.recipient.as_str())
            .collect();

        // CRITICAL CHECK: Are counterparties DIFFERENT?
        // Same counterparty = router/aggregator pattern (real trade)
        // Different counterparties = pool + fee addresses (liquidity op)
        let is_match = in_senders.is_disjoint(&out_recipients);

        if is_match {
            info!(
                "H5 (Liquidity Op - Trade, Different Counterparty): Caught tx {} | Hash: {} | Transfers: {} | Original type: {}",
                tx.id,
                tx.attributes.hash,
                transfers.len(),
                tx.attributes.operation_type
            );
        }

        is_match
    }

    /// **Heuristic 6: Detect receive-from-self liquidity operations**
    ///
    /// Targets liquidity operations with impossible/contradictory transaction fields:
    /// - **RECEIVE from yourself**: operation_type="receive" but sent_from=wallet_address
    ///   - Logically impossible: Can't receive something sent from yourself
    ///   - Indicates Zerion misclassification of liquidity operation
    ///
    /// **Pure Structural Pattern:**
    /// - Uses only transaction fields (operation_type, sent_from)
    /// - No hardcoded addresses, no null dependencies (Zerion can genuinely miss data)
    /// - Works for ANY token, ANY protocol
    ///
    /// **Catches:**
    /// - Single-transfer liquidity receives (ORE from pool: 5rTbXvQy, 5CugiDXQ)
    fn is_receive_from_self_liquidity(tx: &ZerionTransaction, wallet_address: &str) -> bool {
        // Receive from yourself (impossible in real p2p transfer)
        // Real receive: sent_from = sender's address (NOT your own)
        // Liquidity receive: sent_from = your address (contradiction!)
        let is_match = tx.attributes.operation_type == "receive"
            && tx.attributes.sent_from == wallet_address;

        if is_match {
            info!(
                "H6 (Receive From Self): Caught tx {} | Hash: {} | Transfers: {} | Original type: {}",
                tx.id,
                tx.attributes.hash,
                tx.attributes.transfers.len(),
                tx.attributes.operation_type
            );
        }

        is_match
    }

    /// **Heuristic 7: Detect multi-transfer liquidity sends**
    ///
    /// Real sends vs liquidity sends differ in transfer count:
    /// - **Real send**: 1 transfer (just the token being sent)
    /// - **Liquidity send**: 2+ transfers (sent token + SOL/WSOL for protocol interaction)
    ///
    /// **Pure Structural Pattern:**
    /// - Uses transfer count and token symbols
    /// - No hardcoded addresses, no null dependencies
    /// - Works for ANY token, ANY protocol
    ///
    /// **Catches:**
    /// - Multi-transfer liquidity sends (ORE to pool with SOL: 5eKCKgTq)
    fn is_multi_transfer_liquidity_send(tx: &ZerionTransaction) -> bool {
        if tx.attributes.operation_type != "send" {
            return false;
        }

        // Real sends: 1 transfer (just the sent token)
        // Liquidity sends: 2+ transfers
        if tx.attributes.transfers.len() <= 1 {
            return false;
        }

        // Check if one of the transfers is SOL/WSOL (protocol interaction marker)
        let has_sol = tx.attributes.transfers.iter().any(|t| {
            t.fungible_info.as_ref()
                .map(|info| info.symbol == "SOL" || info.symbol == "WSOL")
                .unwrap_or(false)
        });

        if has_sol {
            info!(
                "H7 (Multi-Transfer Liquidity Send): Caught tx {} | Hash: {} | Transfers: {} | Original type: {}",
                tx.id,
                tx.attributes.hash,
                tx.attributes.transfers.len(),
                tx.attributes.operation_type
            );
        }

        has_sol
    }

    pub fn convert_to_financial_events(
        &self,
        transactions: &[ZerionTransaction],
        wallet_address: &str,
    ) -> ConversionResult {
        let start_time = std::time::Instant::now();
        let mut events = Vec::new();
        let mut processed_count = 0u32;
        let mut skipped_count = 0u32;
        let mut error_count = 0u32;
        let mut incomplete_trades_count = 0u32;  // NEW: Track incomplete trades
        let mut multi_hop_contexts: HashMap<String, MultiHopSwapContext> = HashMap::new();  // NEW: Track multi-hop contexts

        info!(
            "🔄 Converting {} transactions to financial events for wallet: {}",
            transactions.len(),
            wallet_address
        );

        for (tx_index, tx) in transactions.iter().enumerate() {
            debug!(
                "🔍 Processing transaction {}/{}: {} (hash: {}, type: {})",
                tx_index + 1,
                transactions.len(),
                tx.id,
                tx.attributes.hash,
                tx.attributes.operation_type
            );

            // RECLASSIFY MISCLASSIFIED TRANSACTIONS
            // Zerion API sometimes misclassifies DeFi operations:
            // - "Add Liquidity" is labeled as "trade" (should be "deposit")
            // - "Liquidity Operations" are labeled as "trade" with same counterparty (should be "deposit")
            // - "Protocol Interactions" are labeled as "send" (should be "deposit")
            // - "Liquidity Removals" are labeled as "send" with 2 tokens out (should be "deposit")
            // - "Liquidity Additions" are labeled as "receive" with 2 tokens in (should be "deposit")
            // HEURISTICS H1-H7 COMMENTED OUT FOR TESTING - H8 ($2 threshold) remains active in job_orchestrator
            let effective_operation_type = tx.attributes.operation_type.as_str();

            /* HEURISTICS DISABLED FOR TESTING
            let effective_operation_type = if Self::is_misclassified_add_liquidity(tx) {
                info!(
                    "🔄 Reclassified tx {} (hash: {}) from 'trade' to 'deposit' (Add Liquidity detected: {} tokens sent to same pool)",
                    tx.id, tx.attributes.hash, tx.attributes.transfers.len()
                );
                "deposit"
            } else if Self::is_liquidity_operation_trade(tx) {
                info!(
                    "🔄 Reclassified tx {} (hash: {}) from 'trade' to 'deposit' (Liquidity operation detected: same counterparty for in/out transfers)",
                    tx.id, tx.attributes.hash
                );
                "deposit"
            } else if Self::is_different_counterparty_liquidity(tx) {
                info!(
                    "🔄 Reclassified tx {} (hash: {}) from 'trade' to 'deposit' (Liquidity operation detected: different counterparties with known pool/fee addresses)",
                    tx.id, tx.attributes.hash
                );
                "deposit"
            } else if Self::is_add_liquidity_send(tx) {
                info!(
                    "🔄 Reclassified tx {} (hash: {}) from 'send' to 'deposit' (Liquidity Removal detected: 2 tokens out including SOL/WSOL)",
                    tx.id, tx.attributes.hash
                );
                "deposit"
            } else if Self::is_remove_liquidity_receive(tx) {
                info!(
                    "🔄 Reclassified tx {} (hash: {}) from 'receive' to 'deposit' (Liquidity Addition detected: 2 tokens in including SOL/WSOL)",
                    tx.id, tx.attributes.hash
                );
                "deposit"
            } else if Self::is_receive_from_self_liquidity(tx, wallet_address) {
                info!(
                    "🔄 Reclassified tx {} (hash: {}) from 'receive' to 'deposit' (Heuristic 6: Receive from same wallet)",
                    tx.id, tx.attributes.hash
                );
                "deposit"
            } else if Self::is_multi_transfer_liquidity_send(tx) {
                info!(
                    "🔄 Reclassified tx {} (hash: {}) from 'send' to 'deposit' (Heuristic 7: Multi-transfer send with SOL/WSOL)",
                    tx.id, tx.attributes.hash
                );
                "deposit"
            } else {
                tx.attributes.operation_type.as_str()
            };
            */

            // Process based on effective (reclassified) operation type
            match effective_operation_type {
                "trade" => {
                    processed_count += 1;
                    let transfer_count = tx.attributes.transfers.len();
                    debug!(
                        "💱 Transaction {}: {} transfers to process (TRADE)",
                        tx.id, transfer_count
                    );

                    // Extract chain_id from transaction relationships
                    let chain_id = tx
                        .relationships
                        .as_ref()
                        .and_then(|rel| rel.chain.as_ref())
                        .map(|chain| chain.data.id.as_str())
                        .unwrap_or("unknown");

                    // NEW: Use implicit swap pricing for trades
                    let trade_pairs = Self::pair_trade_transfers(&tx.attributes.transfers);

                    debug!(
                        "📊 Transaction {}: Grouped into {} trade pair(s)",
                        tx.id, trade_pairs.len()
                    );

                    let mut tx_events = 0u32;
                    for trade_pair in trade_pairs {
                        // Check if trade is complete
                        if trade_pair.in_transfers.is_empty() || trade_pair.out_transfers.is_empty() {
                            incomplete_trades_count += 1;
                            warn!(
                                "Incomplete trade detected in tx {} (hash: {}): {} IN transfers, {} OUT transfers",
                                tx.id, tx.attributes.hash,
                                trade_pair.in_transfers.len(),
                                trade_pair.out_transfers.len()
                            );
                        }

                        let pair_events = self.convert_trade_pair_to_events(tx, &trade_pair, wallet_address, chain_id, &mut multi_hop_contexts);
                        tx_events += pair_events.len() as u32;

                        for event in pair_events {
                            debug!(
                                "✅ Created {} event: {} {} @ ${:.10} = ${:.2}",
                                if event.event_type == NewEventType::Buy { "BUY" } else { "SELL" },
                                event.quantity,
                                event.token_symbol,
                                event.usd_price_per_token,
                                event.usd_value
                            );
                            events.push(event);
                        }
                    }

                    debug!(
                        "📊 Transaction {}: {} transfers → {} events (via trade pairing)",
                        tx.id, transfer_count, tx_events
                    );
                }
                "send" => {
                    processed_count += 1;
                    let transfer_count = tx.attributes.transfers.len();
                    debug!(
                        "📤 Transaction {}: {} transfers to process (SEND)",
                        tx.id, transfer_count
                    );

                    let mut tx_events = 0u32;
                    let chain_id = tx
                        .relationships
                        .as_ref()
                        .and_then(|rel| rel.chain.as_ref())
                        .map(|chain| chain.data.id.as_str())
                        .unwrap_or("unknown");

                    for (transfer_index, transfer) in tx.attributes.transfers.iter().enumerate() {
                        debug!(
                            "🔄 Processing transfer {}/{} in tx {} (chain: {}): {} {} (direction: {})",
                            transfer_index + 1,
                            transfer_count,
                            tx.id,
                            chain_id,
                            transfer.quantity.numeric,
                            transfer.fungible_info.as_ref().map(|f| &f.symbol).unwrap_or(&"UNKNOWN".to_string()),
                            transfer.direction
                        );

                        match self.convert_transfer_to_event(tx, transfer, wallet_address, chain_id) {
                            Some(event) => {
                                debug!(
                                    "✅ Created {} event: {} {} @ {} USD = {} USD",
                                    if event.event_type == NewEventType::Buy {
                                        "BUY"
                                    } else {
                                        "SELL"
                                    },
                                    event.quantity,
                                    event.token_symbol,
                                    event.usd_price_per_token,
                                    event.usd_value
                                );
                                events.push(event);
                                tx_events += 1;
                            }
                            None => {
                                let skip_reason = if transfer.fungible_info.is_none() {
                                    "missing fungible_info (token metadata)"
                                } else if transfer.price.is_none() && transfer.value.is_none() {
                                    "both price and value are null"
                                } else {
                                    "conversion failed (check earlier warnings for details)"
                                };

                                warn!("⚠️ Skipped transfer {}/{} in tx {} (hash: {}) due to: {} (price: {:?}, value: {:?})",
                                      transfer_index + 1, transfer_count, tx.id, tx.attributes.hash,
                                      skip_reason,
                                      transfer.price, transfer.value);
                                error_count += 1;
                            }
                        }
                    }

                    debug!(
                        "📊 Transaction {}: {} transfers → {} events",
                        tx.id, transfer_count, tx_events
                    );
                }
                "deposit" => {
                    // Deposit transactions (including reclassified Add Liquidity and Protocol Interactions)
                    // have no P&L impact - they're one-sided movements to protocols/pools

                    // TODO: REMOVE AFTER DEBUGGING - Enhanced verbose logging for deposit skips
                    let transfer_symbols: Vec<String> = tx.attributes.transfers.iter()
                        .filter_map(|t| t.fungible_info.as_ref().map(|f| f.symbol.clone()))
                        .collect();
                    info!(
                        "⏭️  [DEBUG] Skipping DEPOSIT: Hash {} | Transfers: {} | Tokens: [{}] | Original type: {}",
                        tx.attributes.hash,
                        tx.attributes.transfers.len(),
                        transfer_symbols.join(", "),
                        tx.attributes.operation_type
                    );

                    skipped_count += 1;
                }
                _ => {
                    debug!(
                        "⏭️ Skipping transaction {} (type: {})",
                        tx.id, tx.attributes.operation_type
                    );
                    skipped_count += 1;
                }
            }
        }

        let total_elapsed = start_time.elapsed();
        let processing_rate = if total_elapsed.as_millis() > 0 {
            (transactions.len() as f64 / total_elapsed.as_millis() as f64 * 1000.0) as u32
        } else {
            0
        };

        info!(
            "✅ Conversion complete: {} transactions → {} financial events in {}ms",
            transactions.len(),
            events.len(),
            total_elapsed.as_millis()
        );
        info!(
            "📊 Processing stats: {} processed, {} skipped, {} errors",
            processed_count, skipped_count, error_count
        );
        info!(
            "⏱️ Processing rate: {} transactions/second",
            processing_rate
        );

        if error_count > 0 {
            warn!(
                "⚠️ {} transfers had data quality issues and were skipped",
                error_count
            );
        }

        if incomplete_trades_count > 0 {
            info!(
                "📊 Detected {} incomplete trade(s) with only OUT transfers",
                incomplete_trades_count
            );
        }

        info!(
            "📊 Multi-hop contexts tracked: {} transactions",
            multi_hop_contexts.len()
        );

        ConversionResult {
            events,
            skipped_transactions: Vec::new(),
            incomplete_trades_count,
            multi_hop_contexts,
        }
    }

    fn convert_transfer_to_event(
        &self,
        tx: &ZerionTransaction,
        transfer: &ZerionTransfer,
        wallet_address: &str,
        chain_id: &str,
    ) -> Option<NewFinancialEvent> {
        self.convert_transfer_to_event_with_swap_info(tx, transfer, wallet_address, chain_id, None, None, None)
    }

    fn convert_transfer_to_event_with_swap_info(
        &self,
        tx: &ZerionTransaction,
        transfer: &ZerionTransfer,
        wallet_address: &str,
        chain_id: &str,
        swap_input_token: Option<String>,
        swap_input_quantity: Option<Decimal>,
        swap_input_usd_value: Option<Decimal>,
    ) -> Option<NewFinancialEvent> {
        // Check if fungible_info is available, if not skip this transfer
        let fungible_info = match &transfer.fungible_info {
            Some(info) => info,
            None => {
                warn!(
                    "⚠️  Skipping transfer in tx {} due to missing fungible_info (this can happen with tokens that have no current holdings)",
                    tx.id
                );
                return None;
            }
        };

        // All transfers (including SOL sends) are treated as trading events for P&L calculation

        let amount = match Self::parse_decimal_with_precision_handling(&transfer.quantity.numeric) {
            Ok(amt) => amt,
            Err(e) => {
                warn!(
                    "Failed to parse amount '{}' after precision handling: {}",
                    transfer.quantity.numeric, e
                );
                return None;
            }
        };

        // Determine event type based on operation type and direction
        let event_type = match tx.attributes.operation_type.as_str() {
            "trade" => match transfer.direction.as_str() {
                "in" | "self" => NewEventType::Buy,  // "self" means tokens received into same wallet (common in DEX swaps)
                "out" => NewEventType::Sell,
                _ => {
                    warn!("Unknown direction in trade: {}", transfer.direction);
                    return None;
                }
            },
            "send" => {
                // All sends are treated as sells (disposing of tokens)
                match transfer.direction.as_str() {
                    "out" => NewEventType::Sell,
                    _ => {
                        // Skip "in" transfers for sends (those are receives, handled by "receive" operation type)
                        return None;
                    }
                }
            },
            "receive" => {
                // Handle received tokens (airdrops, transfers from other wallets)
                match transfer.direction.as_str() {
                    "in" => NewEventType::Receive,
                    _ => {
                        // Skip "out" transfers for receives (doesn't make logical sense)
                        return None;
                    }
                }
            }
            _ => {
                warn!(
                    "Unexpected operation type: {}",
                    tx.attributes.operation_type
                );
                return None;
            }
        };

        // Extract token address for the specific chain
        let mint_address = match fungible_info
            .implementations
            .iter()
            .find(|impl_| impl_.chain_id == chain_id)
            .and_then(|impl_| impl_.address.as_ref())
        {
            Some(addr) => addr,
            None => {
                // Log available implementations for debugging
                let available_chains: Vec<String> = fungible_info
                    .implementations
                    .iter()
                    .map(|impl_| impl_.chain_id.clone())
                    .collect();

                warn!(
                    "⚠️  No {} implementation found for token {} in tx {}. Available chains: {:?}",
                    chain_id,
                    fungible_info.symbol,
                    tx.id,
                    available_chains
                );
                return None;
            }
        };

        // Handle potentially null price/value fields with smart inference
        let (usd_price_per_token, usd_value) = match (transfer.price, transfer.value) {
            (Some(price), Some(value)) => {
                // Both price and value available - use directly
                debug!(
                    "✅ Using direct price data: price=${:.6}, value=${:.6} for {}",
                    price, value, fungible_info.symbol
                );
                (
                    Decimal::from_f64_retain(price).unwrap_or(Decimal::ZERO),
                    Decimal::from_f64_retain(value).unwrap_or(Decimal::ZERO),
                )
            }
            (Some(price), None) => {
                // Price available but no value - calculate value = price * quantity
                let calculated_value = price * amount.to_f64().unwrap_or(0.0);
                info!(
                    "🔄 Inferring value from price: price=${:.6} * quantity={} = ${:.6} for {}",
                    price, amount, calculated_value, fungible_info.symbol
                );
                (
                    Decimal::from_f64_retain(price).unwrap_or(Decimal::ZERO),
                    Decimal::from_f64_retain(calculated_value).unwrap_or(Decimal::ZERO),
                )
            }
            (None, Some(value)) => {
                // Value available but no price - calculate price = value / quantity
                let quantity_f64 = amount.to_f64().unwrap_or(0.0);
                if quantity_f64 > 0.0 {
                    let calculated_price = value / quantity_f64;
                    info!(
                        "🔄 Inferring price from value: value=${:.6} / quantity={} = ${:.6} for {}",
                        value, amount, calculated_price, fungible_info.symbol
                    );
                    (
                        Decimal::from_f64_retain(calculated_price).unwrap_or(Decimal::ZERO),
                        Decimal::from_f64_retain(value).unwrap_or(Decimal::ZERO),
                    )
                } else {
                    warn!(
                        "⚠️  Cannot calculate price: zero quantity for {}",
                        fungible_info.symbol
                    );
                    (
                        Decimal::ZERO,
                        Decimal::from_f64_retain(value).unwrap_or(Decimal::ZERO),
                    )
                }
            }
            (None, None) => {
                // Both price and value are null - skip this transfer
                // extract_skipped_transactions() will identify it from raw data for BirdEye enrichment
                // TODO: REMOVE AFTER DEBUGGING - Enhanced verbose logging for NULL transfers
                info!(
                    "⚠️  [DEBUG] Skipping NULL transfer: {} ({}) | TX: {} | Hash: {} | Direction: {:?} | Qty: {:?} | Operation: {} (will be enriched by BirdEye)",
                    fungible_info.symbol,
                    mint_address,
                    tx.id,
                    tx.attributes.hash,
                    transfer.direction,
                    transfer.quantity.float,
                    tx.attributes.operation_type
                );
                return None;
            }
        };

        Some(NewFinancialEvent {
            wallet_address: wallet_address.to_string(),
            token_address: mint_address.clone(),
            token_symbol: fungible_info.symbol.clone(),
            chain_id: chain_id.to_string(),
            event_type,
            quantity: amount,
            usd_price_per_token,
            usd_value,
            swap_input_token,
            swap_input_quantity,
            swap_input_usd_value,
            swap_output_token: None,
            swap_output_quantity: None,
            swap_output_usd_value: None,
            timestamp: tx.attributes.mined_at,
            transaction_hash: tx.attributes.hash.clone(),
            original_operation_type: Some(tx.attributes.operation_type.clone()),
        })
    }

    /// Extract information about transactions that would be skipped (missing price/value data)
    /// This is used for enrichment via BirdEye historical price API
    /// multi_hop_contexts: Contains context for multi-hop swaps needing enrichment
    pub fn extract_skipped_transaction_info(
        &self,
        transactions: &[ZerionTransaction],
        wallet_address: &str,
        multi_hop_contexts: &HashMap<String, MultiHopSwapContext>,
    ) -> Vec<SkippedTransactionInfo> {
        let mut skipped_info = Vec::new();

        // PHASE 2 OPTIMIZATION: Track RECEIVE event filtering
        let mut receives_filtered = 0usize;

        for tx in transactions {
            // === HEURISTICS H1-H7 COMMENTED OUT FOR TESTING ===
            // H8 ($2 threshold) remains active in job_orchestrator

            /* HEURISTICS DISABLED FOR TESTING
            // === CRITICAL: Apply same reclassification as convert_to_financial_events ===
            // Skip transactions that would be reclassified as "deposit" (add liquidity, protocol interactions, liquidity removals/additions)
            // These should NOT be enriched because they have no P&L impact
            if Self::is_misclassified_add_liquidity(tx) {
                debug!(
                    "⏭️ Skipping add-liquidity tx {} in extract_skipped_transaction_info (no P&L impact)",
                    tx.attributes.hash
                );
                continue;
            }
            if Self::is_liquidity_operation_trade(tx) {
                debug!(
                    "⏭️ Skipping liquidity-operation tx {} in extract_skipped_transaction_info (no P&L impact)",
                    tx.attributes.hash
                );
                continue;
            }
            if Self::is_different_counterparty_liquidity(tx) {
                debug!(
                    "⏭️ Skipping different-counterparty liquidity tx {} in extract_skipped_transaction_info (no P&L impact)",
                    tx.attributes.hash
                );
                continue;
            }
            if Self::is_add_liquidity_send(tx) {
                debug!(
                    "⏭️ Skipping liquidity-removal tx {} in extract_skipped_transaction_info (no P&L impact)",
                    tx.attributes.hash
                );
                continue;
            }
            if Self::is_remove_liquidity_receive(tx) {
                debug!(
                    "⏭️ Skipping liquidity-addition tx {} in extract_skipped_transaction_info (no P&L impact)",
                    tx.attributes.hash
                );
                continue;
            }
            if Self::is_receive_from_self_liquidity(tx, wallet_address) {
                debug!(
                    "⏭️ Skipping receive-from-self liquidity tx {} in extract_skipped_transaction_info (Heuristic 6: no P&L impact)",
                    tx.attributes.hash
                );
                continue;
            }
            if Self::is_multi_transfer_liquidity_send(tx) {
                debug!(
                    "⏭️ Skipping multi-transfer liquidity send tx {} in extract_skipped_transaction_info (Heuristic 7: no P&L impact)",
                    tx.attributes.hash
                );
                continue;
            }
            */

            // Only process trade, send, and receive types
            if !matches!(
                tx.attributes.operation_type.as_str(),
                "trade" | "send" | "receive"
            ) {
                continue;
            }

            // Extract chain_id
            let chain_id = tx
                .relationships
                .as_ref()
                .and_then(|r| r.chain.as_ref())
                .map(|c| c.data.id.clone())
                .unwrap_or_else(|| "solana".to_string());

            // Check each transfer
            for transfer in &tx.attributes.transfers {
                // Skip if no fungible_info
                let fungible_info = match &transfer.fungible_info {
                    Some(info) => info,
                    None => continue,
                };

                // Only collect skip info if BOTH price and value are None
                if transfer.price.is_none() && transfer.value.is_none() {
                    // Parse amount
                    let amount = match Self::parse_decimal_with_precision_handling(&transfer.quantity.numeric) {
                        Ok(amt) => amt,
                        Err(_) => continue, // Skip if can't parse amount
                    };

                    // Determine event type
                    let event_type = match tx.attributes.operation_type.as_str() {
                        "trade" => match transfer.direction.as_str() {
                            "in" => NewEventType::Buy,
                            "out" => NewEventType::Sell,
                            _ => continue,
                        },
                        "send" => match transfer.direction.as_str() {
                            "out" => NewEventType::Sell,
                            _ => continue,
                        },
                        "receive" => match transfer.direction.as_str() {
                            "in" => NewEventType::Receive,
                            _ => continue,
                        },
                        _ => continue,
                    };

                    // PHASE 2 OPTIMIZATION: Skip RECEIVE events from enrichment (zero cost basis)
                    // RECEIVE events have hardcoded zero cost basis in P&L engine (pnl_core/src/new_pnl_engine.rs:1358)
                    // They don't contribute to total_invested and entire sale proceeds = profit
                    // Enriching them wastes BirdEye API calls with no P&L impact
                    if event_type == NewEventType::Receive {
                        receives_filtered += 1;
                        debug!(
                            "⏭️  Skipping RECEIVE event for {} from enrichment (zero cost basis, no P&L impact)",
                            fungible_info.symbol
                        );
                        continue;
                    }

                    // Extract token address for the specific chain
                    let mint_address = match fungible_info
                        .implementations
                        .iter()
                        .find(|impl_| impl_.chain_id == chain_id)
                        .and_then(|impl_| impl_.address.as_ref())
                    {
                        Some(addr) => addr.clone(),
                        None => continue, // Skip if no implementation for this chain
                    };

                    // === MULTI-HOP CONTEXT POPULATION ===
                    // Check if this transaction is in the multi-hop contexts
                    let multi_hop_context = multi_hop_contexts.get(&tx.attributes.hash);
                    let (is_multi_hop, swap_input_token, swap_input_qty, other_transfers) = if let Some(context) = multi_hop_context {
                        // This is a multi-hop swap transaction
                        // For BUY events, collect OUT-side transfers as swap inputs
                        let out_transfers: Vec<TransferSummary> = context.all_transfers.iter()
                            .filter(|t| t.direction == "out")
                            .cloned()
                            .collect();

                        let swap_token = if out_transfers.len() == 1 {
                            Some(out_transfers[0].token_symbol.clone())
                        } else if !out_transfers.is_empty() {
                            let symbols: Vec<String> = out_transfers.iter().map(|t| t.token_symbol.clone()).collect();
                            Some(format!("Multi-token ({})", symbols.join("+")))
                        } else {
                            None
                        };

                        let swap_qty = if out_transfers.len() == 1 {
                            Some(out_transfers[0].quantity)
                        } else {
                            None
                        };

                        info!(
                            "🔄 Multi-hop swap detected for {}: swap_input = {:?}, {} other transfers",
                            fungible_info.symbol,
                            swap_token,
                            context.all_transfers.len()
                        );

                        (true, swap_token, swap_qty, context.all_transfers.clone())
                    } else {
                        // Not a multi-hop swap
                        (false, None, None, Vec::new())
                    };
                    // === END MULTI-HOP CONTEXT POPULATION ===

                    // Create skip info
                    let skip_info = SkippedTransactionInfo {
                        zerion_tx_id: tx.id.clone(),
                        tx_hash: tx.attributes.hash.clone(),
                        wallet_address: wallet_address.to_string(),
                        token_mint: mint_address,
                        token_symbol: fungible_info.symbol.clone(),
                        token_amount: amount,
                        event_type,
                        timestamp: tx.attributes.mined_at,
                        unix_timestamp: tx.attributes.mined_at.timestamp(),
                        chain_id: chain_id.clone(),
                        skip_reason: "missing_price_and_value".to_string(),
                        // Multi-hop context
                        is_multi_hop_swap: is_multi_hop,
                        swap_input_token,
                        swap_input_quantity: swap_input_qty,
                        other_transfers_in_tx: other_transfers,
                    };

                    // TODO: REMOVE AFTER DEBUGGING - Enhanced verbose logging for enrichment identification
                    info!(
                        "📋 [DEBUG] Identified for enrichment: {} {} | Hash: {} | Event Type: {:?} | Amount: {} | Timestamp: {} {}",
                        skip_info.token_symbol,
                        skip_info.token_mint,
                        skip_info.tx_hash,
                        skip_info.event_type,
                        skip_info.token_amount,
                        skip_info.timestamp,
                        if is_multi_hop { "[MULTI-HOP]" } else { "" }
                    );

                    skipped_info.push(skip_info);
                }
            }
        }

        if !skipped_info.is_empty() {
            info!("📊 Found {} transactions needing price enrichment", skipped_info.len());
        }

        // Log RECEIVE optimization summary
        if receives_filtered > 0 {
            info!(
                "📊 RECEIVE optimization: {} receives filtered (zero cost basis, saves BirdEye calls)",
                receives_filtered
            );
        }

        skipped_info
    }
}

