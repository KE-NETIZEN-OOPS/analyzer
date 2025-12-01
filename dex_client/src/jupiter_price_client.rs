use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use thiserror::Error;
use tracing::{debug, error, info, warn};

/// Jupiter Price API V3 client for fetching current token prices on Solana
///
/// This client uses the Jupiter Price API V3 Lite endpoint (https://lite-api.jup.ag/price/v3)
/// which has a rate limit of 1 request per second but is free (no API key required).
///
/// Key features:
/// - Automatic batching (max 50 tokens per request as per API limit)
/// - 1 second delay between batches to respect rate limits
/// - Infinite retry with exponential backoff for 429 (rate limit) errors
/// - 3 retries with delay for non-recoverable errors (4xx, 5xx, network)
/// - Returns only tokens that have prices (missing tokens are silently omitted)
pub struct JupiterPriceClient {
    client: Client,
    base_url: String,
    rate_limit_delay_ms: u64,
    max_retry_delay_ms: u64,
    non_recoverable_retry_attempts: u32,
    non_recoverable_retry_delay_ms: u64,
}

/// Response from Jupiter Price API V3 for a single token
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JupiterPriceData {
    pub usd_price: f64,
    pub block_id: u64,
    pub decimals: u8,
    pub price_change_24h: Option<f64>,
}

/// Complete response from Jupiter Price API V3
/// Maps token mint addresses to their price data
type JupiterPriceResponse = HashMap<String, JupiterPriceData>;

#[derive(Error, Debug)]
pub enum JupiterPriceError {
    #[error("HTTP request failed: {0}")]
    HttpError(String),

    #[error("Rate limit exceeded (429): {0}")]
    RateLimitExceeded(String),

    #[error("Server error (5xx): {0}")]
    ServerError(String),

    #[error("Client error (4xx): {0}")]
    ClientError(String),

    #[error("Network error: {0}")]
    NetworkError(String),

    #[error("JSON parse error: {0}")]
    ParseError(String),

    #[error("All retry attempts exhausted: {0}")]
    RetryExhausted(String),
}

impl JupiterPriceClient {
    /// Create a new Jupiter Price API client
    ///
    /// # Arguments
    /// * `base_url` - Base URL for Jupiter Price API (e.g., "https://lite-api.jup.ag/price/v3")
    /// * `rate_limit_delay_ms` - Milliseconds to wait between batches (default: 1000)
    /// * `max_retry_delay_ms` - Maximum backoff delay for 429 retries (default: 30000)
    /// * `non_recoverable_retry_attempts` - Number of retries for non-429 errors (default: 3)
    /// * `non_recoverable_retry_delay_ms` - Delay between non-429 retries (default: 2000)
    pub fn new(
        base_url: String,
        rate_limit_delay_ms: u64,
        max_retry_delay_ms: u64,
        non_recoverable_retry_attempts: u32,
        non_recoverable_retry_delay_ms: u64,
    ) -> Result<Self, JupiterPriceError> {
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| JupiterPriceError::NetworkError(format!("Failed to build HTTP client: {}", e)))?;

        Ok(Self {
            client,
            base_url,
            rate_limit_delay_ms,
            max_retry_delay_ms,
            non_recoverable_retry_attempts,
            non_recoverable_retry_delay_ms,
        })
    }

    /// Fetch current prices for multiple tokens
    ///
    /// This method automatically handles:
    /// - Batching (splits into chunks of 50 tokens)
    /// - Rate limiting (1 second delay between batches)
    /// - Retries for both 429 and non-429 errors
    ///
    /// # Arguments
    /// * `token_addresses` - Set of Solana token mint addresses
    /// * `_chain` - Chain identifier (ignored, Jupiter is Solana-only)
    ///
    /// # Returns
    /// HashMap of token addresses to their USD prices (f64)
    /// Tokens without prices are simply not included in the response
    ///
    /// # Errors
    /// Returns error only if all retry attempts are exhausted
    pub async fn get_current_prices(
        &self,
        token_addresses: &HashSet<String>,
        _chain: &str,
    ) -> Result<HashMap<String, f64>, JupiterPriceError> {
        if token_addresses.is_empty() {
            info!("[JUPITER] No token addresses to fetch prices for");
            return Ok(HashMap::new());
        }

        let token_vec: Vec<String> = token_addresses.iter().cloned().collect();
        let total_tokens = token_vec.len();

        info!("[JUPITER] Fetching current prices for {} tokens", total_tokens);

        // Batch size: 50 tokens per request (API limit)
        const BATCH_SIZE: usize = 50;

        let mut all_prices = HashMap::new();
        let chunks: Vec<&[String]> = token_vec.chunks(BATCH_SIZE).collect();
        let total_batches = chunks.len();

        info!("[JUPITER] Split into {} batch(es) of up to {} tokens", total_batches, BATCH_SIZE);

        for (batch_idx, chunk) in chunks.into_iter().enumerate() {
            let batch_num = batch_idx + 1;
            info!("[JUPITER BATCH {}/{}] Fetching {} tokens", batch_num, total_batches, chunk.len());

            // Fetch this batch with full retry logic
            match self.fetch_price_batch_with_retries(chunk).await {
                Ok(batch_prices) => {
                    info!("[JUPITER BATCH {}/{}] Successfully fetched {} prices",
                          batch_num, total_batches, batch_prices.len());

                    // Extract just the USD prices
                    for (token, price_data) in batch_prices {
                        all_prices.insert(token, price_data.usd_price);
                    }
                }
                Err(e) => {
                    // If a batch fails after all retries, fail the entire operation
                    error!("[JUPITER BATCH {}/{}] Failed after all retries: {}", batch_num, total_batches, e);
                    return Err(e);
                }
            }

            // Rate limiting: Wait 1 second between batches (unless this is the last batch)
            if batch_idx < total_batches - 1 {
                debug!("[JUPITER] Waiting {}ms before next batch (rate limiting)", self.rate_limit_delay_ms);
                tokio::time::sleep(Duration::from_millis(self.rate_limit_delay_ms)).await;
            }
        }

        info!("[JUPITER] Successfully fetched total {} prices from {} batch(es)",
              all_prices.len(), total_batches);

        Ok(all_prices)
    }

    /// Fetch a single batch of prices with full retry logic
    ///
    /// This implements a two-level retry strategy:
    /// 1. Outer level: Retries non-recoverable errors (4xx, 5xx, network) N times with fixed delay
    /// 2. Inner level: Infinite retry for 429 (rate limit) with exponential backoff
    async fn fetch_price_batch_with_retries(
        &self,
        tokens: &[String],
    ) -> Result<JupiterPriceResponse, JupiterPriceError> {
        let mut attempt = 0;

        loop {
            attempt += 1;

            // Try to fetch with 429-handling (infinite retry for rate limits)
            match self.fetch_price_batch_with_429_handling(tokens).await {
                Ok(prices) => {
                    if attempt > 1 {
                        info!("[JUPITER RETRY] Succeeded on attempt {}", attempt);
                    }
                    return Ok(prices);
                }
                Err(e) => {
                    // Check if we should retry
                    if attempt >= self.non_recoverable_retry_attempts {
                        error!("[JUPITER RETRY] Failed after {} attempts: {}", attempt, e);
                        return Err(JupiterPriceError::RetryExhausted(format!(
                            "Failed after {} attempts: {}",
                            attempt, e
                        )));
                    }

                    warn!(
                        "[JUPITER RETRY] Attempt {}/{} failed: {}. Retrying after {}ms...",
                        attempt, self.non_recoverable_retry_attempts, e, self.non_recoverable_retry_delay_ms
                    );

                    tokio::time::sleep(Duration::from_millis(self.non_recoverable_retry_delay_ms)).await;
                }
            }
        }
    }

    /// Fetch a single batch with infinite retry for 429 errors
    ///
    /// This inner retry handler deals specifically with rate limiting (429) errors.
    /// It will retry forever with exponential backoff until the request succeeds.
    /// All other errors are immediately returned to the outer retry handler.
    async fn fetch_price_batch_with_429_handling(
        &self,
        tokens: &[String],
    ) -> Result<JupiterPriceResponse, JupiterPriceError> {
        let mut backoff_ms = 1000u64; // Start with 1 second

        loop {
            match self.fetch_price_batch_internal(tokens).await {
                Ok(prices) => return Ok(prices),
                Err(JupiterPriceError::RateLimitExceeded(msg)) => {
                    // 429: Retry with exponential backoff
                    warn!(
                        "[JUPITER 429] Rate limited: {}. Retrying after {}ms (exponential backoff)...",
                        msg, backoff_ms
                    );
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;

                    // Exponential backoff with cap
                    backoff_ms = (backoff_ms * 2).min(self.max_retry_delay_ms);
                }
                Err(e) => {
                    // Non-429 error: Return immediately for outer retry handler
                    return Err(e);
                }
            }
        }
    }

    /// Make the actual HTTP request to Jupiter Price API
    ///
    /// This is the lowest-level method that performs the HTTP call.
    /// No retry logic here - just the raw request/response handling.
    async fn fetch_price_batch_internal(
        &self,
        tokens: &[String],
    ) -> Result<JupiterPriceResponse, JupiterPriceError> {
        // Build query parameter: comma-separated token addresses
        let ids = tokens.join(",");

        debug!("[JUPITER HTTP] Requesting prices for {} tokens", tokens.len());

        // Make request: GET /price/v3?ids=addr1,addr2,addr3
        let response = self
            .client
            .get(&self.base_url)
            .query(&[("ids", &ids)])
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    JupiterPriceError::NetworkError(format!("Request timeout: {}", e))
                } else if e.is_connect() {
                    JupiterPriceError::NetworkError(format!("Connection failed: {}", e))
                } else {
                    JupiterPriceError::NetworkError(format!("Network error: {}", e))
                }
            })?;

        let status = response.status();

        // Handle HTTP status codes
        if status.is_success() {
            // Parse response body
            let prices: JupiterPriceResponse = response.json().await.map_err(|e| {
                JupiterPriceError::ParseError(format!("Failed to parse JSON response: {}", e))
            })?;

            debug!(
                "[JUPITER HTTP] Successfully parsed {} prices from response",
                prices.len()
            );

            Ok(prices)
        } else {
            // Error responses
            let error_body = response
                .text()
                .await
                .unwrap_or_else(|_| "Failed to read error body".to_string());

            match status {
                StatusCode::TOO_MANY_REQUESTS => {
                    // 429: Rate limit (handled specially with infinite retry)
                    Err(JupiterPriceError::RateLimitExceeded(format!(
                        "Status: {}, Body: {}",
                        status, error_body
                    )))
                }
                s if s.is_client_error() => {
                    // 4xx: Client error (bad request, auth, etc.)
                    Err(JupiterPriceError::ClientError(format!(
                        "Status: {}, Body: {}",
                        status, error_body
                    )))
                }
                s if s.is_server_error() => {
                    // 5xx: Server error
                    Err(JupiterPriceError::ServerError(format!(
                        "Status: {}, Body: {}",
                        status, error_body
                    )))
                }
                _ => {
                    // Other errors
                    Err(JupiterPriceError::HttpError(format!(
                        "Status: {}, Body: {}",
                        status, error_body
                    )))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_client_creation() {
        let client = JupiterPriceClient::new(
            "https://lite-api.jup.ag/price/v3".to_string(),
            1000,
            30000,
            3,
            2000,
        );
        assert!(client.is_ok());
    }

    #[tokio::test]
    async fn test_empty_token_list() {
        let client = JupiterPriceClient::new(
            "https://lite-api.jup.ag/price/v3".to_string(),
            1000,
            30000,
            3,
            2000,
        )
        .unwrap();

        let result = client.get_current_prices(&HashSet::new(), "solana").await;
        assert!(result.is_ok());
        assert!(result.unwrap().is_empty());
    }
}
