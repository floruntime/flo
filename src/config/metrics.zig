//! Metrics Configuration
//!
//! Configuration types for Prometheus metrics endpoint

/// Metrics configuration
pub const MetricsConfig = struct {
    /// Enable HTTP metrics endpoint for Prometheus scraping
    enabled: bool = true,
    /// Port for metrics HTTP server (0 = derive from listen_port + 1)
    port: u16 = 0,
    /// Bind address for the metrics server.
    ///
    /// Defaults to loopback: /metrics and /status are unauthenticated, so
    /// other hosts scrape them only where an operator binds another address
    /// and sets `[server] plaintext_clients = "trusted-network"`.
    bind: []const u8 = "127.0.0.1",
};
