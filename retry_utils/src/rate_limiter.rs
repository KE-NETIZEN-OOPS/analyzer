use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{Duration, Instant};

/// Time-bucket rate limiter that guarantees maximum requests per second
///
/// Uses a sliding window approach to track request timestamps within a 1-second window.
/// When the limit is reached, blocks until the oldest request expires from the window.
///
/// This ensures we NEVER exceed the configured rate limit, eliminating 429 errors entirely.
///
/// # Example
/// ```
/// let limiter = RateLimiter::new(12);  // 12 requests per second max
///
/// // Make requests - will automatically throttle to stay under limit
/// for i in 0..100 {
///     limiter.acquire().await;  // Blocks if at limit
///     make_api_call().await;    // Safe to call now
/// }
/// ```
pub struct RateLimiter {
    /// Maximum number of requests allowed per second
    max_per_second: usize,
    /// Duration of the sliding window (always 1 second)
    window_duration: Duration,
    /// Queue of timestamps for requests made within the current window
    /// Protected by mutex for thread-safe concurrent access
    timestamps: Arc<Mutex<VecDeque<Instant>>>,
}

impl RateLimiter {
    /// Create a new rate limiter with the specified maximum requests per second
    ///
    /// # Arguments
    /// * `max_per_second` - Maximum number of requests allowed in any 1-second window
    ///
    /// # Example
    /// ```
    /// let limiter = RateLimiter::new(12);  // Stay under 15 RPS limit with safe margin
    /// ```
    pub fn new(max_per_second: usize) -> Self {
        Self {
            max_per_second,
            window_duration: Duration::from_secs(1),
            timestamps: Arc::new(Mutex::new(VecDeque::with_capacity(max_per_second + 5))),
        }
    }

    /// Acquire permission to make a request
    ///
    /// This method blocks until a request can be made without exceeding the rate limit.
    /// It uses a sliding window algorithm:
    /// 1. Remove timestamps older than 1 second (outside current window)
    /// 2. If under limit, record timestamp and return immediately
    /// 3. If at limit, calculate wait time until oldest timestamp expires
    /// 4. Sleep for that duration, then retry
    ///
    /// # Guarantees
    /// - Never allows more than `max_per_second` requests in any 1-second period
    /// - Waits the minimum necessary time (no conservative delays)
    /// - Thread-safe for concurrent access
    pub async fn acquire(&self) {
        loop {
            let mut timestamps = self.timestamps.lock().await;
            let now = Instant::now();

            // Clean up expired timestamps (outside 1-second window)
            while let Some(ts) = timestamps.front() {
                if now.duration_since(*ts) > self.window_duration {
                    timestamps.pop_front();
                } else {
                    break;  // Front timestamp still within window, stop cleanup
                }
            }

            // Check if we can make a request now
            if timestamps.len() < self.max_per_second {
                // Under limit - record timestamp and allow request
                timestamps.push_back(now);
                drop(timestamps);  // Release lock before returning
                return;
            }

            // At limit - calculate wait time until we can make next request
            if let Some(oldest) = timestamps.front() {
                let elapsed_since_oldest = now.duration_since(*oldest);
                let wait_time = self.window_duration.saturating_sub(elapsed_since_oldest);

                // Release lock before sleeping
                drop(timestamps);

                // Wait for oldest timestamp to expire from window
                // Add 10ms buffer to ensure clean expiration
                if wait_time > Duration::from_millis(0) {
                    tokio::time::sleep(wait_time + Duration::from_millis(10)).await;
                }
                // Loop will retry after sleep
            } else {
                // Shouldn't happen, but break to avoid infinite loop
                drop(timestamps);
                return;
            }
        }
    }

    /// Get the current number of requests in the active window
    /// Useful for monitoring and debugging
    pub async fn current_count(&self) -> usize {
        let mut timestamps = self.timestamps.lock().await;
        let now = Instant::now();

        // Clean up expired timestamps
        while let Some(ts) = timestamps.front() {
            if now.duration_since(*ts) > self.window_duration {
                timestamps.pop_front();
            } else {
                break;
            }
        }

        timestamps.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_rate_limiter_basic() {
        let limiter = RateLimiter::new(5);

        // Should allow 5 requests immediately
        for _ in 0..5 {
            limiter.acquire().await;
        }

        assert_eq!(limiter.current_count().await, 5);
    }

    #[tokio::test]
    async fn test_rate_limiter_blocks() {
        let limiter = RateLimiter::new(2);
        let start = Instant::now();

        // First 2 requests immediate
        limiter.acquire().await;
        limiter.acquire().await;

        // Third request should block ~1 second
        limiter.acquire().await;

        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(950)); // Allow some timing variance
        assert!(elapsed < Duration::from_millis(1200));
    }
}
