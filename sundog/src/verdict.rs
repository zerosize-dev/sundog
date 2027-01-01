//! The read decisions a `Mode::Distributed` fetch makes, written once:
//! what this node's own copy of a key's part makes of a read
//! ([`local_verdict`]), and what this node answers a peer's `Fetch`
//! ([`fetch_serve_verdict`]). `Cache`'s owner loop and `Shard::rearm_local`
//! decide through [`local_verdict`] from one [`Residency`] read before the
//! record, the cluster's fetch responder decides through
//! [`fetch_serve_verdict`] from the part's marks read before the record,
//! and `Cache::explain` reports both. `Cache`'s reads for a fetch decide
//! through [`copy_answers`], which is [`local_verdict`] with the one more
//! outcome a read of a value has: an entry that cannot be read. A read that
//! finds nothing is judged by the part's cold mark on both sides of it,
//! through [`cold_since`]. The read that follows one that finds an entry
//! unreadable, a fetch's or `Shard::rearm_local`'s, is judged through
//! [`after_unreadable`].

use crate::explain::{
    LocalRead, LocalRecord, OwnerProbe, ProbeAnswer, ReadSource, Reads, Residency, ServeVerdict,
};

/// Whether a part's records are served to peers: owned, or mid disown
/// grace. `releasing` runs only for a part not owned, so an owned part
/// never reads the grace marks. Pure; unit tested directly.
pub(crate) fn resident(owns: bool, releasing: impl FnOnce() -> bool) -> bool {
    owns || releasing()
}

/// What this node's copy makes of a read of a key in a part with
/// `residency`, `live` when the engine holds a live entry the read returns.
/// Not owning comes first, then distrust, which beats a hit, then the
/// entry, then a cold part's miss. Pure; unit tested directly.
pub(crate) const fn local_verdict(residency: &Residency, live: bool) -> LocalRead {
    if !residency.owns {
        LocalRead::NotOwner
    } else if residency.distrusted() {
        LocalRead::Distrusted
    } else if live {
        LocalRead::Hit
    } else if residency.cold() {
        LocalRead::ColdMiss
    } else {
        LocalRead::Miss
    }
}

/// [`local_verdict`] of a read of a key for which this node holds `local`:
/// an owned, trusted part whose copy cannot be read answers
/// [`LocalRead::Unreadable`] whatever its cold mark, since only another
/// owner's copy answers it. Pure; unit tested directly.
pub(crate) const fn local_read_of(residency: &Residency, local: &LocalRecord) -> LocalRead {
    if matches!(local, LocalRecord::Unreadable) && reads_local(residency) {
        LocalRead::Unreadable
    } else {
        local_verdict(residency, local.is_live())
    }
}

/// The residency a read that found nothing is judged by: `before`, read
/// ahead of the record, with the cold mark also set when the part is marked
/// after it, as `marked_after` says. An entry can leave a part between the
/// two, and a mark that clears during the read is not trusted. Pure; unit
/// tested directly.
pub(crate) const fn cold_since(before: Residency, marked_after: bool) -> Residency {
    Residency {
        cold_marked: before.cold_marked || marked_after,
        ..before
    }
}

/// What a fetch's or a re-arm's read of this node's copy of a key found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CopyRead<V> {
    /// A live value.
    Value(V),
    /// No live entry.
    Nothing,
    /// A live entry spilled here whose value cannot be read.
    Unreadable,
}

impl<V> CopyRead<V> {
    /// The value, for a read that has no third outcome to report.
    pub(crate) fn into_value(self) -> Option<V> {
        match self {
            Self::Value(value) => Some(value),
            Self::Nothing | Self::Unreadable => None,
        }
    }
}

/// Whether this node's copy answers a fetch of a key in a part with
/// `residency` whose read came to `read`: by [`local_verdict`] for a value
/// and for nothing, and never for an unreadable entry, which only another
/// owner's copy answers. Pure; unit tested directly.
pub(crate) const fn copy_answers<V>(residency: &Residency, read: &CopyRead<V>) -> bool {
    match read {
        CopyRead::Value(_) => local_verdict(residency, true).answers(),
        CopyRead::Nothing => local_verdict(residency, false).answers(),
        CopyRead::Unreadable => false,
    }
}

/// What a read of a key makes, after an earlier read of it in the same call
/// found it unreadable, of `again` and of the `record` the node holds for
/// the key after that. A value stands. Nothing is a miss only for a key
/// deleted or lapsed since, and is otherwise still unreadable: a damaged
/// entry the earlier read dropped leaves no record. Pure; unit tested
/// directly.
pub(crate) fn after_unreadable<V>(again: CopyRead<V>, record: &LocalRecord) -> CopyRead<V> {
    match (again, record) {
        (CopyRead::Nothing, LocalRecord::Tombstone { .. } | LocalRecord::Lapsed { .. }) => {
            CopyRead::Nothing
        }
        (
            CopyRead::Nothing,
            LocalRecord::Absent | LocalRecord::Live { .. } | LocalRecord::Unreadable,
        ) => CopyRead::Unreadable,
        (again @ (CopyRead::Value(_) | CopyRead::Unreadable), _) => again,
    }
}

/// Whether a read in a part with `residency` consults the local copy at
/// all: the [`local_verdict`] of a hit answers. Pure; unit tested directly.
pub(crate) const fn reads_local(residency: &Residency) -> bool {
    local_verdict(residency, true).answers()
}

/// [`fetch_serve_verdict`]'s inputs: the part's marks, read before the
/// record, and whether the record read found one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent inputs to one verdict; its tests exhaust their product"
)]
pub(crate) struct ServeInputs {
    /// The part is unverified or stale.
    pub(crate) distrusted: bool,
    /// The responder holds a record for the key it serves, live or a
    /// tombstone, in a resident part.
    pub(crate) served: bool,
    /// The asker's view hash equals the responder's.
    pub(crate) views_match: bool,
    /// The part is cold.
    pub(crate) cold: bool,
}

/// What this node answers a peer's `Fetch`: distrust declines even a held
/// record, a held record is served whatever the views say, a view
/// mismatch then sends the asker back for a fresher view, and only a warm
/// part's miss is definitive. Pure; unit tested directly.
pub(crate) const fn fetch_serve_verdict(inputs: ServeInputs) -> ServeVerdict {
    if inputs.distrusted {
        ServeVerdict::DeclineDistrusted
    } else if inputs.served {
        ServeVerdict::Serve
    } else if !inputs.views_match {
        ServeVerdict::Stale
    } else if inputs.cold {
        ServeVerdict::DeclineCold
    } else {
        ServeVerdict::Miss
    }
}

/// What this node answers a peer's `Fetch` sent with an equal view hash,
/// for a part with `residency` holding `local`: [`fetch_serve_verdict`]
/// with the record served exactly when `records_for` sends one, a held
/// record in a resident part. A resident, trusted part whose copy cannot be
/// read is declined, as the responder declines a key it cannot read. Pure;
/// unit tested directly.
pub(crate) const fn serves_peers(residency: &Residency, local: &LocalRecord) -> ServeVerdict {
    if matches!(local, LocalRecord::Unreadable) && residency.resident() && !residency.distrusted() {
        return ServeVerdict::DeclineUnreadable;
    }
    fetch_serve_verdict(ServeInputs {
        distrusted: residency.distrusted(),
        served: residency.resident() && local.is_held(),
        views_match: true,
        cold: residency.cold(),
    })
}

/// Where a fetch takes its answer, given what this node's copy makes of it
/// and each other owner's answer in rendezvous order: the local copy when
/// it answers, else the first owner whose answer a fetch takes, else none.
/// A stale view counts as no answer. Pure; unit tested directly.
pub(crate) fn read_source(local: LocalRead, probes: &[OwnerProbe]) -> ReadSource {
    match local {
        LocalRead::Hit => ReadSource::Local { hit: true },
        LocalRead::Miss => ReadSource::Local { hit: false },
        LocalRead::NotOwner
        | LocalRead::Distrusted
        | LocalRead::ColdMiss
        | LocalRead::Unreadable => probes
            .iter()
            .find_map(|probe| match probe.answer {
                ProbeAnswer::Held(rec) => Some(ReadSource::Owner {
                    node: probe.node,
                    hit: rec.reads == Reads::Value,
                }),
                ProbeAnswer::Miss => Some(ReadSource::Owner {
                    node: probe.node,
                    hit: false,
                }),
                ProbeAnswer::StaleView { .. }
                | ProbeAnswer::Declined
                | ProbeAnswer::Unreached(_) => None,
            })
            .unwrap_or(ReadSource::Unavailable),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::time::Duration;

    use super::*;

    /// The read and serve rules written out longhand as plain boolean
    /// conditions, apart from `Residency` and the verdict types, so the
    /// tests compare two writings of each rule.
    #[allow(
        clippy::fn_params_excessive_bools,
        reason = "each parameter is one of the rule's conditions"
    )]
    mod legacy {
        /// The read rule of the owner loop and `rearm_local`: the local copy
        /// answers iff the part is owned and trusted and the read hit or the
        /// part is warm.
        pub(super) fn answers_locally(
            owns: bool,
            unverified: bool,
            live: bool,
            cold: bool,
        ) -> bool {
            owns && !unverified && (live || !cold)
        }

        /// What the fetch responder replies, past its no-shard and
        /// not-distributed checks.
        #[derive(Debug, PartialEq, Eq)]
        pub(super) enum Reply {
            Unavailable,
            FoundSome,
            Stale,
            FoundNone,
        }

        pub(super) fn handler(
            unverified: bool,
            held: bool,
            views_match: bool,
            cold: bool,
        ) -> Reply {
            if unverified {
                return Reply::Unavailable;
            }
            if held {
                return Reply::FoundSome;
            }
            if !views_match {
                return Reply::Stale;
            }
            if cold {
                return Reply::Unavailable;
            }
            Reply::FoundNone
        }

        /// `ShardOps::is_cold_part`'s rule.
        pub(super) fn is_cold(cold_marked: bool, unsettled: bool, owns: bool) -> bool {
            cold_marked || (unsettled && owns)
        }

        /// `ResidencySet::is_unverified`'s rule.
        pub(super) fn is_unverified(unverified: bool, stale: bool) -> bool {
            unverified || stale
        }

        /// `Shard::is_resident_part`'s rule.
        pub(super) fn is_resident(owns: bool, releasing: bool) -> bool {
            owns || releasing
        }
    }

    /// Every [`Residency`]: each of the five marks on and off, with and
    /// without a disown grace running.
    fn every_residency() -> Vec<Residency> {
        let mut all = Vec::new();
        for bits in 0u8..32 {
            for releasing_for in [None, Some(Duration::from_millis(5))] {
                all.push(Residency {
                    owns: bits & 1 != 0,
                    releasing_for,
                    cold_marked: bits & 2 != 0,
                    unsettled: bits & 4 != 0,
                    unverified: bits & 8 != 0,
                    stale: bits & 16 != 0,
                });
            }
        }
        all
    }

    #[test]
    fn residency_derivations_match_the_longhand_definitions() {
        for r in every_residency() {
            assert_eq!(
                r.cold(),
                legacy::is_cold(r.cold_marked, r.unsettled, r.owns),
                "{r:?}"
            );
            assert_eq!(r.implicitly_cold(), r.cold() && !r.cold_marked, "{r:?}");
            assert_eq!(
                r.distrusted(),
                legacy::is_unverified(r.unverified, r.stale),
                "{r:?}"
            );
            assert_eq!(
                r.resident(),
                legacy::is_resident(r.owns, r.releasing_for.is_some()),
                "{r:?}"
            );
        }
        for owns in [false, true] {
            assert_eq!(
                Residency::new(owns),
                Residency {
                    owns,
                    releasing_for: None,
                    cold_marked: false,
                    unsettled: false,
                    unverified: false,
                    stale: false,
                }
            );
        }
    }

    #[test]
    fn local_verdict_matches_the_longhand_read_rule() {
        let mut seen = HashSet::new();
        for r in every_residency() {
            for live in [false, true] {
                let verdict = local_verdict(&r, live);
                seen.insert(format!("{verdict:?}"));
                assert_eq!(
                    verdict.answers(),
                    legacy::answers_locally(r.owns, r.distrusted(), live, r.cold()),
                    "{r:?} live={live}: {verdict:?}"
                );
                let expected = if !r.owns {
                    LocalRead::NotOwner
                } else if r.distrusted() {
                    LocalRead::Distrusted
                } else if live {
                    LocalRead::Hit
                } else if r.cold() {
                    LocalRead::ColdMiss
                } else {
                    LocalRead::Miss
                };
                assert_eq!(verdict, expected, "{r:?} live={live}");
                assert_eq!(
                    local_verdict(
                        &Residency {
                            releasing_for: None,
                            ..r
                        },
                        live
                    ),
                    verdict,
                    "a disown grace changes no local verdict"
                );
            }
        }
        assert_eq!(seen.len(), 5, "every verdict occurs: {seen:?}");
    }

    #[test]
    fn an_unreadable_copy_is_unreadable_where_the_part_is_read_and_else_as_absent() {
        for r in every_residency() {
            let read = local_read_of(&r, &LocalRecord::Unreadable);
            if reads_local(&r) {
                assert_eq!(read, LocalRead::Unreadable, "{r:?}");
            } else {
                assert_eq!(read, local_verdict(&r, false), "{r:?}");
            }
            assert_eq!(
                local_read_of(&r, &LocalRecord::Absent),
                local_verdict(&r, false),
                "{r:?}"
            );
        }
    }

    #[test]
    fn cold_since_keeps_a_mark_seen_before_or_after() {
        for r in every_residency() {
            for marked_after in [false, true] {
                assert_eq!(
                    cold_since(r, marked_after),
                    Residency {
                        cold_marked: r.cold_marked || marked_after,
                        ..r
                    },
                    "{r:?} marked_after={marked_after}"
                );
            }
        }
    }

    #[test]
    fn reads_local_is_the_gate_before_a_read() {
        for r in every_residency() {
            assert_eq!(reads_local(&r), r.owns && !r.distrusted(), "{r:?}");
            if !reads_local(&r) {
                assert!(
                    !local_verdict(&r, true).answers() && !local_verdict(&r, false).answers(),
                    "a part the gate skips never answers locally: {r:?}"
                );
            }
        }
    }

    #[test]
    fn copy_answers_is_the_local_verdict_and_never_for_an_unreadable_entry() {
        for r in every_residency() {
            assert_eq!(
                copy_answers(&r, &CopyRead::Value(1u8)),
                local_verdict(&r, true).answers(),
                "{r:?}"
            );
            assert_eq!(
                copy_answers::<u8>(&r, &CopyRead::Nothing),
                local_verdict(&r, false).answers(),
                "{r:?}"
            );
            assert!(!copy_answers::<u8>(&r, &CopyRead::Unreadable), "{r:?}");
        }
    }

    #[test]
    fn copy_read_into_value_holds_only_a_value() {
        assert_eq!(CopyRead::Value(1u8).into_value(), Some(1));
        assert_eq!(CopyRead::<u8>::Nothing.into_value(), None);
        assert_eq!(CopyRead::<u8>::Unreadable.into_value(), None);
    }

    #[test]
    fn after_unreadable_takes_nothing_as_a_miss_only_for_a_deleted_or_lapsed_key() {
        use crate::explain::Lapse;
        let version = crate::hlc::Hlc {
            wall_ms: 1,
            logical: 0,
            node: crate::node::NodeId::from(9u64),
        };
        let cases = [
            (LocalRecord::Absent, CopyRead::Unreadable),
            (LocalRecord::Unreadable, CopyRead::Unreadable),
            (LocalRecord::Tombstone { version }, CopyRead::Nothing),
            (
                LocalRecord::Live {
                    version,
                    expires_at_ms: None,
                    spilled: true,
                },
                CopyRead::Unreadable,
            ),
            (
                LocalRecord::Lapsed {
                    version,
                    expires_at_ms: Some(1),
                    cause: Lapse::Expired,
                },
                CopyRead::Nothing,
            ),
        ];
        for (record, of_nothing) in cases {
            assert_eq!(
                after_unreadable::<u8>(CopyRead::Nothing, &record),
                of_nothing,
                "{record:?}"
            );
            assert_eq!(
                after_unreadable(CopyRead::Value(1u8), &record),
                CopyRead::Value(1),
                "{record:?}"
            );
            assert_eq!(
                after_unreadable::<u8>(CopyRead::Unreadable, &record),
                CopyRead::Unreadable,
                "{record:?}"
            );
        }
    }

    /// Every [`ServeInputs`].
    fn every_serve_input() -> Vec<ServeInputs> {
        (0u8..16)
            .map(|bits| ServeInputs {
                distrusted: bits & 1 != 0,
                served: bits & 2 != 0,
                views_match: bits & 4 != 0,
                cold: bits & 8 != 0,
            })
            .collect()
    }

    /// The reply `ClusterRequestHandler::fetch` sends for `verdict`.
    fn reply_of(verdict: ServeVerdict) -> legacy::Reply {
        match verdict {
            ServeVerdict::Serve => legacy::Reply::FoundSome,
            ServeVerdict::Stale => legacy::Reply::Stale,
            ServeVerdict::Miss => legacy::Reply::FoundNone,
            ServeVerdict::DeclineDistrusted
            | ServeVerdict::DeclineCold
            | ServeVerdict::DeclineUnreadable => legacy::Reply::Unavailable,
        }
    }

    #[test]
    fn fetch_serve_verdict_matches_the_longhand_handler() {
        let mut seen = HashSet::new();
        for inputs in every_serve_input() {
            let verdict = fetch_serve_verdict(inputs);
            seen.insert(format!("{verdict:?}"));
            assert_eq!(
                reply_of(verdict),
                legacy::handler(
                    inputs.distrusted,
                    inputs.served,
                    inputs.views_match,
                    inputs.cold
                ),
                "{inputs:?}: {verdict:?}"
            );
        }
        assert_eq!(seen.len(), 5, "every verdict occurs: {seen:?}");
    }

    #[test]
    fn the_read_decisions_differ_where_the_code_differs() {
        let cold_owned = Residency {
            cold_marked: true,
            ..Residency::new(true)
        };
        assert_eq!(
            local_verdict(&cold_owned, false),
            LocalRead::ColdMiss,
            "a held tombstone is no live entry: a cold owned part asks the owners"
        );
        assert_eq!(
            fetch_serve_verdict(ServeInputs {
                distrusted: false,
                served: true,
                views_match: true,
                cold: true,
            }),
            ServeVerdict::Serve,
            "while the responder serves the tombstone it holds there"
        );

        let releasing = Residency {
            releasing_for: Some(Duration::from_secs(1)),
            ..Residency::new(false)
        };
        assert_eq!(local_verdict(&releasing, true), LocalRead::NotOwner);
        assert!(
            releasing.resident(),
            "the reader needs ownership; the responder serves a releasing part's records"
        );

        assert_eq!(
            fetch_serve_verdict(ServeInputs {
                distrusted: false,
                served: true,
                views_match: false,
                cold: false,
            }),
            ServeVerdict::Serve,
            "only the responder compares views, and a held record beats a mismatch"
        );
        assert_eq!(
            fetch_serve_verdict(ServeInputs {
                distrusted: false,
                served: false,
                views_match: true,
                cold: false,
            }),
            ServeVerdict::Miss,
            "the responder's miss takes an equal view hash for an equal view"
        );

        let distrusted = Residency {
            stale: true,
            ..Residency::new(true)
        };
        assert_eq!(local_verdict(&distrusted, true), LocalRead::Distrusted);
        assert_eq!(
            fetch_serve_verdict(ServeInputs {
                distrusted: true,
                served: true,
                views_match: true,
                cold: false,
            }),
            ServeVerdict::DeclineDistrusted,
            "distrust beats a hit on both sides"
        );
    }

    #[test]
    fn resident_is_owns_or_releasing_and_reads_the_grace_only_when_not_owned() {
        for owns in [false, true] {
            for releasing in [false, true] {
                let mut asked = false;
                assert_eq!(
                    resident(owns, || {
                        asked = true;
                        releasing
                    }),
                    legacy::is_resident(owns, releasing)
                );
                assert_eq!(asked, !owns, "owns={owns}");
            }
        }
    }

    fn probe(node: u64, answer: ProbeAnswer) -> OwnerProbe {
        OwnerProbe {
            node: crate::node::NodeId::from(node),
            answer,
        }
    }

    fn held(reads: Reads) -> ProbeAnswer {
        ProbeAnswer::Held(crate::explain::ProbedRecord {
            version: crate::hlc::Hlc {
                wall_ms: 1,
                logical: 0,
                node: crate::node::NodeId::from(9u64),
            },
            expires_at_ms: None,
            reads,
        })
    }

    #[test]
    fn read_source_takes_the_local_copy_then_the_first_answering_owner() {
        use crate::explain::Unreached;
        let owner = |node: u64, hit: bool| ReadSource::Owner {
            node: crate::node::NodeId::from(node),
            hit,
        };
        let probes = [
            probe(2, ProbeAnswer::Declined),
            probe(3, held(Reads::Value)),
            probe(4, ProbeAnswer::Miss),
        ];
        assert_eq!(
            read_source(LocalRead::Hit, &probes),
            ReadSource::Local { hit: true },
            "a local answer ignores the owners"
        );
        assert_eq!(
            read_source(LocalRead::Miss, &probes),
            ReadSource::Local { hit: false }
        );
        for local in [
            LocalRead::NotOwner,
            LocalRead::Distrusted,
            LocalRead::ColdMiss,
            LocalRead::Unreadable,
        ] {
            assert_eq!(read_source(local, &probes), owner(3, true), "{local:?}");
            assert_eq!(
                read_source(local, &[]),
                ReadSource::Unavailable,
                "no other owner, as for a cold sole owner: {local:?}"
            );
        }
        assert_eq!(
            read_source(
                LocalRead::NotOwner,
                &[
                    probe(
                        2,
                        ProbeAnswer::StaleView {
                            responder_view_hash: 5
                        }
                    ),
                    probe(3, ProbeAnswer::Unreached(Unreached::TimedOut)),
                ]
            ),
            ReadSource::Unavailable,
            "a stale view and an unreached owner are no answer"
        );
        assert_eq!(
            read_source(
                LocalRead::NotOwner,
                &[probe(2, held(Reads::Deleted)), probe(3, held(Reads::Value))]
            ),
            owner(2, false),
            "the first owner's tombstone is the answer, a miss"
        );
        for reads in [Reads::Expired, Reads::Undecodable] {
            assert_eq!(
                read_source(LocalRead::ColdMiss, &[probe(2, held(reads))]),
                owner(2, false),
                "{reads:?}"
            );
        }
        assert_eq!(
            read_source(LocalRead::ColdMiss, &[probe(4, ProbeAnswer::Miss)]),
            owner(4, false)
        );
    }

    #[test]
    fn serves_peers_is_the_handler_verdict_for_an_equal_hash() {
        use crate::explain::Lapse;
        let version = crate::hlc::Hlc {
            wall_ms: 1,
            logical: 0,
            node: crate::node::NodeId::from(9u64),
        };
        let records = [
            LocalRecord::Absent,
            LocalRecord::Tombstone { version },
            LocalRecord::Live {
                version,
                expires_at_ms: None,
                spilled: true,
            },
            LocalRecord::Lapsed {
                version,
                expires_at_ms: Some(1),
                cause: Lapse::Expired,
            },
            LocalRecord::Unreadable,
        ];
        let mut seen = HashSet::new();
        for r in every_residency() {
            for local in records {
                let verdict = serves_peers(&r, &local);
                seen.insert(format!("{verdict:?}"));
                let expected = if matches!(local, LocalRecord::Unreadable)
                    && r.resident()
                    && !r.distrusted()
                {
                    ServeVerdict::DeclineUnreadable
                } else {
                    fetch_serve_verdict(ServeInputs {
                        distrusted: r.distrusted(),
                        served: r.resident() && local.is_held(),
                        views_match: true,
                        cold: r.cold(),
                    })
                };
                assert_eq!(verdict, expected, "{r:?} {local:?}");
                assert_ne!(verdict, ServeVerdict::Stale, "an equal hash is never stale");
            }
        }
        assert_eq!(seen.len(), 5, "every verdict but Stale occurs: {seen:?}");
    }

    #[test]
    fn answers_is_true_only_for_the_answering_variants() {
        assert!(LocalRead::Hit.answers());
        assert!(LocalRead::Miss.answers());
        assert!(!LocalRead::NotOwner.answers());
        assert!(!LocalRead::Distrusted.answers());
        assert!(!LocalRead::ColdMiss.answers());
        assert!(!LocalRead::Unreadable.answers());
    }
}
