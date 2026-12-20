use escrow_chain::ChainError;
use escrow_github::GithubError;
use escrow_payouts::PayoutError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("database: {0}")]
    Db(#[from] sqlx::Error),
    #[error("github: {0}")]
    Github(#[from] GithubError),
    #[error("chain: {0}")]
    Chain(#[from] ChainError),
    #[error("payout: {0}")]
    Payout(#[from] PayoutError),
    /// The handler did not finish within its per-kind limit (#344). The job is retried like any transient failure.
    #[error("{0}")]
    Timeout(String),
    #[error("bad webhook payload: {0}")]
    Payload(String),
    #[error("{0}")]
    Other(String),
}

impl EngineError {
    /// When the failure was a GitHub rate limit, the time GitHub will accept calls again.
    pub fn retry_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        match self {
            Self::Github(e) => e.retry_at(),
            _ => None,
        }
    }

    /// Worth retrying later. A bad payload or a permission failure will fail the same way next time.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Db(_) | Self::Timeout(_) => true,
            Self::Github(e) => e.is_transient(),
            Self::Chain(e) => e.is_transient(),
            Self::Payout(PayoutError::Db(_) | PayoutError::Transient(_)) => true,
            Self::Payout(PayoutError::Chain(e)) => e.is_transient(),
            Self::Payout(PayoutError::Other(_)) | Self::Payload(_) | Self::Other(_) => false,
        }
    }
}
