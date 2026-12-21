//! Status vocabularies. Stored as text in Postgres (with CHECK constraints) and serialized in the
//! exact upper-case spelling the web app already expects.

use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

macro_rules! text_enum {
    ($(#[$m:meta])* $name:ident { $($variant:ident => $text:literal, $label:literal, $kind:ident),+ $(,)? }) => {
        $(#[$m])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub enum $name { $(#[serde(rename = $text)] $variant),+ }

        impl $name {
            pub const ALL: &'static [$name] = &[$($name::$variant),+];
            pub fn as_str(self) -> &'static str { match self { $($name::$variant => $text),+ } }
            /// Human-readable label for clients. Stable: part of the public API.
            pub fn label(self) -> &'static str { match self { $($name::$variant => $label),+ } }
            /// Coarse category clients map to a color. Stable: part of the public API.
            pub fn kind(self) -> StatusKind { match self { $($name::$variant => StatusKind::$kind),+ } }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(self.as_str()) }
        }
        impl FromStr for $name {
            type Err = String;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                match s { $($text => Ok($name::$variant),)+ other => Err(format!("unknown {}: {other}", stringify!($name))) }
            }
        }
    };
}

/// Coarse category of a status, for picking a color: `pending`, `active`, `success`, `warning` or `error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StatusKind {
    Pending,
    Active,
    Success,
    Warning,
    Error,
}

text_enum!(
    /// Mirrors the contract's `Status`. Only the indexer writes it, from chain events.
    BountyStatus {
        Open => "OPEN", "Open", Active,
        Released => "RELEASED", "Paid out", Success,
        Refunded => "REFUNDED", "Refunded", Warning,
        Disputed => "DISPUTED", "In dispute", Warning,
        Resolved => "RESOLVED", "Dispute resolved", Success,
    }
);

text_enum!(
    PayoutStatus {
        PendingWallet => "PENDING_WALLET", "Waiting for wallet", Pending,
        Queued => "QUEUED", "Queued", Pending,
        Submitted => "SUBMITTED", "Submitted", Active,
        Confirmed => "CONFIRMED", "Paid", Success,
        Failed => "FAILED", "Failed", Error,
        AwaitingMaintainer => "AWAITING_MAINTAINER", "Awaiting maintainer", Warning,
    }
);

text_enum!(
    DisputeStatus {
        Requested => "requested", "Dispute requested", Pending,
        OpenedOnchain => "opened_onchain", "Dispute open", Warning,
        Resolved => "resolved", "Dispute resolved", Success,
        Rejected => "rejected", "Dispute rejected", Error,
        Expired => "expired", "Dispute expired", Warning,
    }
);

impl BountyStatus {
    /// Names the contract reports (`Open`, `Released`, ...), as returned by `get_bounty`.
    pub fn from_contract_name(name: &str) -> Option<Self> {
        Some(match name {
            "Open" => Self::Open,
            "Released" => Self::Released,
            "Refunded" => Self::Refunded,
            "Disputed" => Self::Disputed,
            "Resolved" => Self::Resolved,
            _ => return None,
        })
    }

    /// A bounty that can still be claimed or disputed.
    pub fn is_active(self) -> bool {
        matches!(self, Self::Open | Self::Disputed)
    }
}

impl PayoutStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Confirmed | Self::Failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_every_variant() {
        for s in BountyStatus::ALL {
            assert_eq!(s.as_str().parse::<BountyStatus>().unwrap(), *s);
        }
        for s in PayoutStatus::ALL {
            assert_eq!(s.as_str().parse::<PayoutStatus>().unwrap(), *s);
        }
        for s in DisputeStatus::ALL {
            assert_eq!(s.as_str().parse::<DisputeStatus>().unwrap(), *s);
        }
    }

    #[test]
    fn json_spelling_matches_the_web_app() {
        assert_eq!(serde_json::to_string(&BountyStatus::Released).unwrap(), "\"RELEASED\"");
        assert_eq!(serde_json::to_string(&PayoutStatus::AwaitingMaintainer).unwrap(), "\"AWAITING_MAINTAINER\"");
        assert_eq!(serde_json::to_string(&DisputeStatus::OpenedOnchain).unwrap(), "\"opened_onchain\"");
    }

    #[test]
    fn every_variant_has_a_stable_label_and_kind() {
        use StatusKind::*;
        let bounty: Vec<_> = BountyStatus::ALL.iter().map(|s| (s.label(), s.kind())).collect();
        assert_eq!(
            bounty,
            [("Open", Active), ("Paid out", Success), ("Refunded", Warning), ("In dispute", Warning), ("Dispute resolved", Success)]
        );
        let payout: Vec<_> = PayoutStatus::ALL.iter().map(|s| (s.label(), s.kind())).collect();
        assert_eq!(
            payout,
            [
                ("Waiting for wallet", Pending),
                ("Queued", Pending),
                ("Submitted", Active),
                ("Paid", Success),
                ("Failed", Error),
                ("Awaiting maintainer", Warning),
            ]
        );
        let dispute: Vec<_> = DisputeStatus::ALL.iter().map(|s| (s.label(), s.kind())).collect();
        assert_eq!(
            dispute,
            [("Dispute requested", Pending), ("Dispute open", Warning), ("Dispute resolved", Success), ("Dispute rejected", Error), ("Dispute expired", Warning)]
        );
        assert_eq!(serde_json::to_string(&Warning).unwrap(), "\"warning\"");
    }

    #[test]
    fn unknown_values_are_errors() {
        assert!("open".parse::<BountyStatus>().is_err());
        assert!("".parse::<PayoutStatus>().is_err());
    }

    #[test]
    fn contract_names_map_to_statuses() {
        assert_eq!(BountyStatus::from_contract_name("Disputed"), Some(BountyStatus::Disputed));
        assert_eq!(BountyStatus::from_contract_name("nope"), None);
        assert!(BountyStatus::Open.is_active() && BountyStatus::Disputed.is_active());
        assert!(!BountyStatus::Released.is_active());
    }
}
