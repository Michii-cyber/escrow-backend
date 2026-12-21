//! Decoding of the contract's events (see `contracts/bounty_escrow/src/events.rs`).
//!
//! Lifecycle and settlement events change what we show and `fees_withdrawn` goes to the audit log; `config`,
//! `paused`, `unpaused` and `upgraded` are recognised and ignored. A *tracked* event that is malformed is an
//! error, never a silent skip: the indexer would rather stop and alert than index something wrong.

use crate::{
    error::ChainError,
    scval::{Fields, read_address, read_symbol, read_u64},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use stellar_xdr::{Limits, ReadXdr, ScVal, ScVec};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChainEvent {
    Funded {
        id: u64,
        maintainer: String,
        repo_id: u64,
        issue: u64,
        token: String,
        amount: i128,
        fee_bps: u32,
        deadline: u64,
        relayer_allowed: bool,
    },
    Released {
        id: u64,
        winner: String,
        net: i128,
        fee: i128,
        caller: String,
        deferred: bool,
        pr_number: u64,
    },
    ReleasedSplit { id: u64, payouts: Vec<SplitPayout>, deferred: Vec<String> },
    DeadlineExtended { id: u64, old_deadline: u64, new_deadline: u64 },
    DisputeExpired { id: u64, new_deadline: u64 },
    Claimed { id: u64, winner: String, net: i128 },
    Refunded {
        id: u64,
        amount: i128,
    },
    Disputed {
        id: u64,
        caller: String,
    },
    Resolved {
        id: u64,
        winner: Option<String>,
        winner_net: i128,
        fee: i128,
        maintainer_amount: i128,
        winner_deferred: bool,
    },
    /// The treasury took accrued fees out of the contract. Not tied to any bounty.
    FeesWithdrawn {
        token: String,
        treasury: String,
        amount: i128,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitPayout { pub winner: String, pub amount: i128 }

impl ChainEvent {
    /// The bounty the event belongs to; `None` for treasury events.
    pub fn bounty_id(&self) -> Option<u64> {
        match self {
            Self::Funded { id, .. }
            | Self::Released { id, .. }
            | Self::Refunded { id, .. }
            | Self::Disputed { id, .. }
            | Self::Resolved { id, .. }
            | Self::ReleasedSplit { id, .. }
            | Self::DeadlineExtended { id, .. }
            | Self::DisputeExpired { id, .. }
            | Self::Claimed { id, .. } => Some(*id),
            Self::FeesWithdrawn { .. } => None,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Funded { .. } => "funded",
            Self::Released { .. } => "released",
            Self::ReleasedSplit { .. } => "released_split",
            Self::DeadlineExtended { .. } => "deadline_extended",
            Self::DisputeExpired { .. } => "dispute_expired",
            Self::Claimed { .. } => "claimed",
            Self::Refunded { .. } => "refunded",
            Self::Disputed { .. } => "disputed",
            Self::Resolved { .. } => "resolved",
            Self::FeesWithdrawn { .. } => "fees_withdrawn",
        }
    }
}

/// One event as the RPC returns it.
#[derive(Debug, Clone)]
pub struct RawEvent {
    /// Ordered and zero-padded: plain string comparison gives chain order.
    pub id: String,
    pub ledger: u32,
    pub tx_hash: String,
    pub ledger_closed_at: String,
    pub topics_b64: Vec<String>,
    pub value_b64: String,
    pub in_successful_contract_call: bool,
}

impl RawEvent {
    pub fn decode(&self) -> Result<Option<ChainEvent>, ChainError> {
        let topics = self.topics_b64.iter().map(|t| decode_scval(t)).collect::<Result<Vec<_>, _>>()?;
        decode_event(&topics, &decode_scval(&self.value_b64)?)
    }
}

pub fn decode_scval(b64: &str) -> Result<ScVal, ChainError> {
    let bytes = STANDARD.decode(b64).map_err(|e| ChainError::Decode(format!("bad base64: {e}")))?;
    Ok(ScVal::from_xdr(bytes, Limits { depth: 64, len: 1 << 20 })?)
}


fn decode_split_payouts(value: &ScVal) -> Result<Vec<SplitPayout>, ChainError> {
    let ScVal::Vec(Some(ScVec(items))) = value else { return Err(ChainError::Decode(format!("expected payout vector, found {}", value.name()))); };
    if items.is_empty() { return Err(ChainError::Decode("released_split contains no payouts".into())); }
    items.iter().map(|item| { let f = Fields::of(item)?; Ok(SplitPayout { winner: f.address("winner")?, amount: f.i128("amount")? }) }).collect()
}

fn decode_address_vec(value: &ScVal) -> Result<Vec<String>, ChainError> {
    let ScVal::Vec(Some(ScVec(items))) = value else { return Err(ChainError::Decode(format!("expected address vector, found {}", value.name()))); };
    items.iter().map(read_address).collect()
}

/// `Ok(None)` for events we do not track; `Err` for a tracked event whose shape is wrong.
pub fn decode_event(topics: &[ScVal], value: &ScVal) -> Result<Option<ChainEvent>, ChainError> {
    let (Some(ScVal::Symbol(ns)), Some(name)) = (topics.first(), topics.get(1)) else {
        return Ok(None);
    };
    if ns.to_utf8_string_lossy() != "bounty" {
        return Ok(None);
    }
    let Ok(name) = read_symbol(name) else {
        return Ok(None);
    };
    // `fees_withdrawn` is keyed by token rather than bounty id: topics are (bounty, fees_withdrawn, token)
    if name == "fees_withdrawn" {
        let wrap = |e: ChainError| ChainError::Decode(format!("event {name}: {e}"));
        let token = topics
            .get(2)
            .ok_or_else(|| ChainError::Decode(format!("event {name}: missing token topic")))
            .and_then(read_address)
            .map_err(wrap)?;
        let f = Fields::of(value).map_err(wrap)?;
        return Ok(Some(ChainEvent::FeesWithdrawn {
            token,
            treasury: f.address("treasury").map_err(wrap)?,
            amount: f.i128("amount").map_err(wrap)?,
        }));
    }
    if !["funded", "released", "released_split", "refunded", "disputed", "resolved", "deadline_extended", "dispute_expired", "claimed"].contains(&name.as_str()) {
        return Ok(None);
    }
    let id = topics
        .get(2)
        .ok_or_else(|| ChainError::Decode(format!("event {name}: missing bounty id topic")))
        .and_then(read_u64)
        .map_err(|e| ChainError::Decode(format!("event {name}: {e}")))?;
    let f = Fields::of(value).map_err(|e| ChainError::Decode(format!("event {name}: {e}")))?;
    let wrap = |e: ChainError| ChainError::Decode(format!("event {name}: {e}"));

    Ok(Some(match name.as_str() {
        "funded" => ChainEvent::Funded {
            id,
            maintainer: f.address("maintainer").map_err(wrap)?,
            repo_id: f.u64("repo_id").map_err(wrap)?,
            issue: f.u64("issue").map_err(wrap)?,
            token: f.address("token").map_err(wrap)?,
            amount: f.i128("amount").map_err(wrap)?,
            fee_bps: f.u32("fee_bps").map_err(wrap)?,
            deadline: f.u64("deadline").map_err(wrap)?,
            relayer_allowed: f.bool("relayer_allowed").map_err(wrap)?,
        },
        "released" => ChainEvent::Released {
            id, winner: f.address("winner").map_err(wrap)?, net: f.i128("net").map_err(wrap)?,
            fee: f.i128("fee").map_err(wrap)?, caller: f.address("caller").map_err(wrap)?,
            deferred: f.bool("deferred").map_err(wrap)?, pr_number: f.u64("pr_number").map_err(wrap)?,
        },
        "released_split" => ChainEvent::ReleasedSplit {
            id, payouts: decode_split_payouts(f.get("payouts").map_err(wrap)?).map_err(wrap)?,
            deferred: decode_address_vec(f.get("deferred").map_err(wrap)?).map_err(wrap)?,
        },
        "deadline_extended" => ChainEvent::DeadlineExtended { id, old_deadline: f.u64("old_deadline").map_err(wrap)?, new_deadline: f.u64("new_deadline").map_err(wrap)? },
        "dispute_expired" => ChainEvent::DisputeExpired { id, new_deadline: f.u64("new_deadline").map_err(wrap)? },
        "claimed" => ChainEvent::Claimed { id, winner: f.address("winner").map_err(wrap)?, net: f.i128("net").map_err(wrap)? },
        "refunded" => ChainEvent::Refunded { id, amount: f.i128("amount").map_err(wrap)? },
        "disputed" => ChainEvent::Disputed { id, caller: f.address("caller").map_err(wrap)? },
        _ => ChainEvent::Resolved {
            id,
            winner: f.opt_address("winner").map_err(wrap)?,
            winner_net: f.i128("winner_net").map_err(wrap)?,
            fee: f.i128("fee").map_err(wrap)?,
            maintainer_amount: f.i128("maintainer_amount").map_err(wrap)?,
            winner_deferred: f.bool("winner_deferred").map_err(wrap)?,
        },
    }))
}

/// The ledger sequence inside an RPC cursor (a TOID: the ledger is the high 32 bits).
pub fn cursor_ledger(cursor: &str) -> u32 {
    cursor.split('-').next().and_then(|s| s.parse::<u64>().ok()).map_or(0, |toid| (toid >> 32) as u32)
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use crate::scval::*;

    pub fn topics(name: &str, id: Option<u64>) -> Vec<ScVal> {
        let mut t = vec![symbol("bounty").unwrap(), symbol(name).unwrap()];
        if let Some(id) = id {
            t.push(u64v(id));
        }
        t
    }

    pub fn funded_value(maintainer: &str, token: &str) -> ScVal {
        map_of(vec![
            ("maintainer", address(maintainer).unwrap()),
            ("repo_id", u64v(1_101_352_203)),
            ("issue", u64v(3)),
            ("token", address(token).unwrap()),
            ("amount", i128v(50_000_000)),
            ("fee_bps", u32v(300)),
            ("deadline", u64v(1_795_000_000)),
            ("relayer_allowed", boolv(true)),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;
    use crate::{keys::testing::identity, scval::*};
    use stellar_xdr::WriteXdr;

    const TOKEN: &str = "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC";

    #[test]
    fn decodes_a_fee_withdrawal_keyed_by_token() {
        let treasury = identity(7).1.address();
        let mut t = topics("fees_withdrawn", None);
        t.push(address(TOKEN).unwrap());
        let value = map_of(vec![("treasury", address(&treasury).unwrap()), ("amount", i128v(1_500_000))]);
        let ev = decode_event(&t, &value).unwrap().unwrap();
        assert_eq!((ev.kind(), ev.bounty_id()), ("fees_withdrawn", None));
        assert_eq!(ev, ChainEvent::FeesWithdrawn { token: TOKEN.into(), treasury, amount: 1_500_000 });
        // a tracked event with the wrong shape is an error, not a skip
        assert!(decode_event(&topics("fees_withdrawn", None), &value).is_err());
        assert!(decode_event(&t, &map_of(vec![("amount", i128v(1))])).is_err());
    }

    #[test]
    fn decodes_funded() {
        let (_, m) = identity(1);
        let ev = decode_event(&topics("funded", Some(4)), &funded_value(&m.address(), TOKEN)).unwrap().unwrap();
        assert_eq!(
            ev,
            ChainEvent::Funded {
                id: 4,
                maintainer: m.address(),
                repo_id: 1_101_352_203,
                issue: 3,
                token: TOKEN.into(),
                amount: 50_000_000,
                fee_bps: 300,
                deadline: 1_795_000_000,
                relayer_allowed: true
            }
        );
        assert_eq!((ev.bounty_id(), ev.kind()), (Some(4), "funded"));
    }

    #[test]
    fn decodes_released_refunded_disputed_resolved() {
        let (_, a) = identity(1);
        let (_, b) = identity(2);
        let rel = map_of(vec![
            ("winner", address(&a.address()).unwrap()),
            ("net", i128v(48_500_000)),
            ("fee", i128v(1_500_000)),
            ("caller", address(&b.address()).unwrap()),
            ("deferred", boolv(false)),
            ("pr_number", u64v(7)),
        ]);
        assert_eq!(
            decode_event(&topics("released", Some(4)), &rel).unwrap(),
            Some(ChainEvent::Released { id: 4, winner: a.address(), net: 48_500_000, fee: 1_500_000, caller: b.address(), deferred: false, pr_number: 7 })
        );
        let refd = map_of(vec![("amount", i128v(7))]);
        assert_eq!(decode_event(&topics("refunded", Some(5)), &refd).unwrap(), Some(ChainEvent::Refunded { id: 5, amount: 7 }));
        let disp = map_of(vec![("caller", address(&b.address()).unwrap())]);
        assert_eq!(decode_event(&topics("disputed", Some(6)), &disp).unwrap(), Some(ChainEvent::Disputed { id: 6, caller: b.address() }));

        let split = map_of(vec![("winner", ScVal::Void), ("winner_net", i128v(0)), ("fee", i128v(0)), ("maintainer_amount", i128v(100)), ("winner_deferred", boolv(false))]);
        assert_eq!(
            decode_event(&topics("resolved", Some(6)), &split).unwrap(),
            Some(ChainEvent::Resolved { id: 6, winner: None, winner_net: 0, fee: 0, maintainer_amount: 100, winner_deferred: false })
        );
        let split2 = map_of(vec![
            ("winner", address(&a.address()).unwrap()),
            ("winner_net", i128v(90)),
            ("fee", i128v(3)),
            ("maintainer_amount", i128v(7)),
            ("winner_deferred", boolv(false)),
        ]);
        assert!(
            matches!(decode_event(&topics("resolved", Some(6)), &split2).unwrap(), Some(ChainEvent::Resolved { winner: Some(w), .. }) if w == a.address())
        );
    }

    #[test]
    fn decodes_deadline_dispute_split_and_claim_events() {
        let (_, winner) = identity(3);
        let (_, caller) = identity(4);
        let payout = map_of(vec![("winner", address(&winner.address()).unwrap()), ("amount", i128v(42))]);
        let split = map_of(vec![
            ("payouts", ScVal::Vec(Some(ScVec(vec![payout].try_into().unwrap())))),
            ("fee", i128v(3)), ("caller", address(&caller.address()).unwrap()),
            ("deferred", ScVal::Vec(Some(ScVec(vec![address(&winner.address()).unwrap()].try_into().unwrap())))),
        ]);
        assert_eq!(decode_event(&topics("released_split", Some(8)), &split).unwrap(),
            Some(ChainEvent::ReleasedSplit { id: 8, payouts: vec![SplitPayout { winner: winner.address(), amount: 42 }], deferred: vec![winner.address()] }));
        let deadline = map_of(vec![("old_deadline", u64v(10)), ("new_deadline", u64v(20))]);
        assert_eq!(decode_event(&topics("deadline_extended", Some(8)), &deadline).unwrap(),
            Some(ChainEvent::DeadlineExtended { id: 8, old_deadline: 10, new_deadline: 20 }));
        let expired = map_of(vec![("new_deadline", u64v(30))]);
        assert_eq!(decode_event(&topics("dispute_expired", Some(8)), &expired).unwrap(),
            Some(ChainEvent::DisputeExpired { id: 8, new_deadline: 30 }));
        let claimed = map_of(vec![("winner", address(&winner.address()).unwrap()), ("net", i128v(42))]);
        assert_eq!(decode_event(&topics("claimed", Some(8)), &claimed).unwrap(),
            Some(ChainEvent::Claimed { id: 8, winner: winner.address(), net: 42 }));
    }

    #[test]
    fn untracked_events_are_ignored_not_errors() {
        let empty = map_of(vec![]);
        for name in ["paused", "unpaused", "upgraded", "config", "mystery"] {
            assert_eq!(decode_event(&topics(name, None), &empty).unwrap(), None, "{name}");
        }
        // a different contract namespace
        assert_eq!(decode_event(&[symbol("transfer").unwrap(), symbol("funded").unwrap()], &empty).unwrap(), None);
        assert_eq!(decode_event(&[], &empty).unwrap(), None);
    }

    #[test]
    fn malformed_tracked_events_are_errors() {
        let (_, m) = identity(1);
        // missing id topic
        assert!(decode_event(&topics("funded", None), &funded_value(&m.address(), TOKEN)).is_err());
        // missing field
        assert!(decode_event(&topics("refunded", Some(1)), &map_of(vec![])).is_err());
        // wrong type
        assert!(decode_event(&topics("refunded", Some(1)), &map_of(vec![("amount", u64v(1))])).is_err());
        // value is not a map
        assert!(decode_event(&topics("refunded", Some(1)), &u64v(1)).is_err());
    }

    #[test]
    fn raw_events_decode_from_base64_xdr() {
        let (_, m) = identity(1);
        let b64 = |v: &ScVal| STANDARD.encode(v.to_xdr(Limits::none()).unwrap());
        let raw = RawEvent {
            id: "0000004294967296-0000000001".into(),
            ledger: 1,
            tx_hash: "ab".repeat(32),
            ledger_closed_at: "2026-11-03T10:00:00Z".into(),
            topics_b64: topics("funded", Some(9)).iter().map(b64).collect(),
            value_b64: b64(&funded_value(&m.address(), TOKEN)),
            in_successful_contract_call: true,
        };
        assert_eq!(raw.decode().unwrap().unwrap().bounty_id(), Some(9));
        let broken = RawEvent { value_b64: "!!!".into(), ..raw };
        assert!(broken.decode().is_err());
    }

    #[test]
    fn cursor_ledger_reads_the_high_bits() {
        assert_eq!(cursor_ledger("0000004294967296-0000000001"), 1);
        assert_eq!(cursor_ledger("0000000000000000-0000000000"), 0);
        assert_eq!(cursor_ledger("garbage"), 0);
        // ledger 2_345_678 in the high 32 bits
        assert_eq!(cursor_ledger(&format!("{:019}-0000000002", 2_345_678u64 << 32)), 2_345_678);
    }

    #[test]
    fn arbitrary_bytes_and_truncated_xdr_never_panic() {
        let samples: &[&[u8]] = &[
            b"",
            b"\x00",
            b"\x00\x00\x00\x10\x00\x00\x00\x01",
            &[0xff; 64],
            &[0, 0, 0, 16, 0, 0, 0, 1].repeat(128), // deeply nested Vec XDR
        ];
        for bytes in samples {
            let b64 = STANDARD.encode(bytes);
            let _ = decode_scval(&b64);
            let raw = RawEvent {
                id: "0-0".into(),
                ledger: 0,
                tx_hash: String::new(),
                ledger_closed_at: String::new(),
                topics_b64: vec![b64.clone()],
                value_b64: b64,
                in_successful_contract_call: true,
            };
            let _ = raw.decode();
        }
        assert!(decode_scval("not!valid!base64").is_err());

        for name in ["funded", "released", "released_split", "refunded", "disputed", "resolved", "deadline_extended", "dispute_expired", "claimed"] {
            let _ = decode_event(&topics(name, Some(1)), &ScVal::Void);
            let _ = decode_event(&topics(name, Some(1)), &ScVal::Map(None));
        }
    }
}
