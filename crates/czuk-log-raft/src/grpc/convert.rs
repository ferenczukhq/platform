//! Conversions between openraft and `czuk-log` types and the messages of
//! the replica protocol v1. Every field is named, so that a change in either
//! side fails to compile instead of changing the bytes on the wire.

use czuk_log::format::{EntryKind, EntryRecord, FormatError, MembershipRecord, NodeAddress};
use czuk_log::replica::Outcome;
use czuk_log::{
    Committed, ConsensusTime, Epoch, MembershipError, NodeId, Position, ProposeError, ReadError,
    RequestNumber, SessionId, StateMachineVersion,
};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse,
    TransferLeaderError, TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::vote::leader_id_std::LeaderId;

use crate::config::{
    LogId, SnapshotMeta, StoredMembership, TypeConfig, from_membership_record, from_record, log_id,
    to_membership_record, to_record,
};
use crate::primary::{Attempt, MembershipChange, ReadIndex};
use crate::proto;

type Vote = <TypeConfig as openraft::RaftTypeConfig>::Vote;

/// A message that does not decode into what it claims to be.
#[derive(Debug)]
pub(crate) struct Malformed(pub(crate) String);

impl std::fmt::Display for Malformed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "malformed message: {}", self.0)
    }
}

impl From<FormatError> for Malformed {
    fn from(error: FormatError) -> Self {
        Self(error.to_string())
    }
}

fn missing(field: &str) -> Malformed {
    Malformed(format!("missing {field}"))
}

pub(crate) fn log_id_to(id: &LogId) -> proto::LogId {
    proto::LogId {
        epoch: id.leader_id.term,
        position: id.index,
    }
}

pub(crate) fn log_id_from(id: &proto::LogId) -> LogId {
    log_id(Epoch::new(id.epoch), Position::new(id.position))
}

fn opt_log_id_to(id: Option<&LogId>) -> Option<proto::LogId> {
    id.map(log_id_to)
}

fn opt_log_id_from(id: Option<&proto::LogId>) -> Option<LogId> {
    id.map(log_id_from)
}

pub(crate) fn vote_to(vote: &Vote) -> proto::Vote {
    let LeaderId { term, voted_for } = vote.leader_id;
    proto::Vote {
        term,
        node: voted_for,
        committed: vote.committed,
    }
}

pub(crate) fn vote_from(vote: Option<&proto::Vote>) -> Result<Vote, Malformed> {
    let vote = vote.ok_or_else(|| missing("vote"))?;
    Ok(Vote {
        leader_id: LeaderId {
            term: vote.term,
            voted_for: vote.node,
        },
        committed: vote.committed,
    })
}

pub(crate) fn vote_request_to(request: &VoteRequest<TypeConfig>) -> proto::VoteRequest {
    let VoteRequest {
        vote,
        last_log_id,
        leadership_transfer_from,
    } = request;
    proto::VoteRequest {
        vote: Some(vote_to(vote)),
        last_log_id: opt_log_id_to(last_log_id.as_ref()),
        leadership_transfer_from: leadership_transfer_from.as_ref().map(vote_to),
    }
}

pub(crate) fn vote_request_from(
    request: &proto::VoteRequest,
) -> Result<VoteRequest<TypeConfig>, Malformed> {
    let mut converted = VoteRequest::new(
        vote_from(request.vote.as_ref())?,
        opt_log_id_from(request.last_log_id.as_ref()),
    );
    converted.leadership_transfer_from = match &request.leadership_transfer_from {
        Some(vote) => Some(vote_from(Some(vote))?),
        None => None,
    };
    Ok(converted)
}

pub(crate) fn vote_response_to(response: &VoteResponse<TypeConfig>) -> proto::VoteResponse {
    let VoteResponse {
        vote,
        vote_granted,
        last_log_id,
    } = response;
    proto::VoteResponse {
        vote: Some(vote_to(vote)),
        vote_granted: *vote_granted,
        last_log_id: opt_log_id_to(last_log_id.as_ref()),
    }
}

pub(crate) fn vote_response_from(
    response: &proto::VoteResponse,
) -> Result<VoteResponse<TypeConfig>, Malformed> {
    Ok(VoteResponse::new(
        vote_from(response.vote.as_ref())?,
        opt_log_id_from(response.last_log_id.as_ref()),
        response.vote_granted,
    ))
}

pub(crate) fn append_request_to(
    request: &AppendEntriesRequest<TypeConfig>,
) -> Result<proto::AppendEntriesRequest, Malformed> {
    let AppendEntriesRequest {
        vote,
        prev_log_id,
        entries,
        leader_commit,
    } = request;
    let entries = entries
        .iter()
        .map(|entry| to_record(entry).encode())
        .collect::<Result<Vec<_>, _>>()?;
    Ok(proto::AppendEntriesRequest {
        vote: Some(vote_to(vote)),
        prev_log_id: opt_log_id_to(prev_log_id.as_ref()),
        entries,
        leader_commit: opt_log_id_to(leader_commit.as_ref()),
    })
}

pub(crate) fn append_request_from(
    request: proto::AppendEntriesRequest,
) -> Result<AppendEntriesRequest<TypeConfig>, Malformed> {
    let entries = request
        .entries
        .iter()
        .map(|frame| Ok(from_record(EntryRecord::decode(frame)?)?))
        .collect::<Result<Vec<_>, Malformed>>()?;
    Ok(AppendEntriesRequest {
        vote: vote_from(request.vote.as_ref())?,
        prev_log_id: opt_log_id_from(request.prev_log_id.as_ref()),
        entries,
        leader_commit: opt_log_id_from(request.leader_commit.as_ref()),
    })
}

pub(crate) fn append_result_to(result: &AppendResult<TypeConfig>) -> proto::AppendEntriesResponse {
    use proto::append_entries_response::Result as Answer;
    let answer = match result {
        Ok(last_log_id) => Answer::Accepted(proto::Accepted {
            last_log_id: opt_log_id_to(last_log_id.as_ref()),
        }),
        Err(AppendError::Conflict { log_id, hint }) => Answer::Conflict(proto::Conflict {
            log_id: Some(log_id_to(log_id)),
            hint: hint.as_ref().map(|hint| proto::ConflictHint {
                log_ids: hint.log_ids.iter().map(log_id_to).collect(),
            }),
        }),
        Err(AppendError::HigherVote(vote)) => Answer::HigherVote(vote_to(vote)),
    };
    proto::AppendEntriesResponse {
        result: Some(answer),
    }
}

pub(crate) fn append_result_from(
    response: &proto::AppendEntriesResponse,
) -> Result<AppendResult<TypeConfig>, Malformed> {
    use proto::append_entries_response::Result as Answer;
    match response.result.as_ref().ok_or_else(|| missing("result"))? {
        Answer::Accepted(accepted) => Ok(Ok(opt_log_id_from(accepted.last_log_id.as_ref()))),
        Answer::Conflict(conflict) => Ok(Err(AppendError::Conflict {
            log_id: log_id_from(conflict.log_id.as_ref().ok_or_else(|| missing("log_id"))?),
            hint: conflict
                .hint
                .as_ref()
                .map(|hint| ConflictHint::new(hint.log_ids.iter().map(log_id_from).collect())),
        })),
        Answer::HigherVote(vote) => Ok(Err(AppendError::HigherVote(vote_from(Some(vote))?))),
    }
}

fn membership_to(record: &MembershipRecord) -> proto::Membership {
    proto::Membership {
        configs: record
            .configs
            .iter()
            .map(|config| proto::NodeSet {
                nodes: config.iter().map(|node| node.get()).collect(),
            })
            .collect(),
        members: record
            .nodes
            .iter()
            .map(|member| proto::Member {
                node: member.node.get(),
                address: member.address.clone(),
            })
            .collect(),
    }
}

fn membership_from(membership: &proto::Membership) -> MembershipRecord {
    MembershipRecord {
        configs: membership
            .configs
            .iter()
            .map(|config| config.nodes.iter().copied().map(NodeId::new).collect())
            .collect(),
        nodes: membership
            .members
            .iter()
            .map(|member| NodeAddress {
                node: NodeId::new(member.node),
                address: member.address.clone(),
            })
            .collect(),
    }
}

pub(crate) fn snapshot_meta_to(vote: &Vote, meta: &SnapshotMeta) -> proto::SnapshotMeta {
    let SnapshotMeta {
        last_log_id,
        last_membership,
    } = meta;
    proto::SnapshotMeta {
        vote: Some(vote_to(vote)),
        last_log_id: opt_log_id_to(last_log_id.as_ref()),
        membership_log_id: opt_log_id_to(last_membership.log_id().as_ref()),
        membership: Some(membership_to(&to_membership_record(
            last_membership.membership(),
        ))),
    }
}

pub(crate) fn snapshot_meta_from(
    meta: &proto::SnapshotMeta,
) -> Result<(Vote, SnapshotMeta), Malformed> {
    let membership = meta
        .membership
        .as_ref()
        .ok_or_else(|| missing("membership"))?;
    let membership = from_membership_record(&membership_from(membership))?;
    Ok((
        vote_from(meta.vote.as_ref())?,
        SnapshotMeta {
            last_log_id: opt_log_id_from(meta.last_log_id.as_ref()),
            last_membership: StoredMembership::new(
                opt_log_id_from(meta.membership_log_id.as_ref()),
                membership,
            ),
        },
    ))
}

pub(crate) fn snapshot_response_to(
    response: &SnapshotResponse<TypeConfig>,
) -> proto::SnapshotResponse {
    proto::SnapshotResponse {
        vote: Some(vote_to(&response.vote)),
    }
}

pub(crate) fn snapshot_response_from(
    response: &proto::SnapshotResponse,
) -> Result<SnapshotResponse<TypeConfig>, Malformed> {
    Ok(SnapshotResponse::new(vote_from(response.vote.as_ref())?))
}

/// A forwarded write: a CZLE frame whose position, epoch and time are zero.
pub(crate) fn entry_kind_to(kind: EntryKind) -> Result<proto::ForwardWriteRequest, Malformed> {
    let record = EntryRecord {
        position: Position::default(),
        epoch: Epoch::default(),
        consensus_time: ConsensusTime::default(),
        kind,
    };
    Ok(proto::ForwardWriteRequest {
        entry: record.encode()?,
    })
}

pub(crate) fn entry_kind_from(
    request: &proto::ForwardWriteRequest,
) -> Result<EntryKind, Malformed> {
    let record = EntryRecord::decode(&request.entry)?;
    match record.kind {
        EntryKind::OpenSession | EntryKind::Command { .. } | EntryKind::Upgrade(_) => {
            Ok(record.kind)
        }
        other => Err(Malformed(format!("{other:?} cannot be forwarded"))),
    }
}

fn committed_to(committed: &Committed) -> proto::Committed {
    proto::Committed {
        position: committed.position.get(),
        response: committed.response.clone(),
    }
}

fn committed_from(committed: &proto::Committed) -> Committed {
    Committed::new(
        Position::new(committed.position),
        committed.response.clone(),
    )
}

pub(crate) fn outcome_to(outcome: &Outcome) -> Result<proto::Outcome, Malformed> {
    use proto::outcome::Outcome as Kind;
    let kind = match outcome {
        Outcome::SessionOpened(session) => {
            Kind::SessionOpened(session.get().to_be_bytes().to_vec())
        }
        Outcome::Applied(committed) => Kind::Applied(committed_to(committed)),
        Outcome::Duplicate(committed) => Kind::Duplicate(committed_to(committed)),
        Outcome::UnknownSession => Kind::UnknownSession(proto::Empty {}),
        Outcome::OutOfOrder { expected } => Kind::OutOfOrderExpected(expected.get()),
        Outcome::Upgraded(position) => Kind::Upgraded(position.get()),
        Outcome::UpgradeRefused { current } => Kind::UpgradeRefusedCurrent(current.get()),
        Outcome::Recorded => Kind::Recorded(proto::Empty {}),
        other => return Err(Malformed(format!("outcome {other:?} has no encoding"))),
    };
    Ok(proto::Outcome {
        outcome: Some(kind),
    })
}

pub(crate) fn outcome_from(outcome: &proto::Outcome) -> Result<Outcome, Malformed> {
    use proto::outcome::Outcome as Kind;
    Ok(
        match outcome.outcome.as_ref().ok_or_else(|| missing("outcome"))? {
            Kind::SessionOpened(bytes) => {
                let bytes: [u8; 16] = bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| Malformed("session id of the wrong length".into()))?;
                Outcome::SessionOpened(SessionId::new(u128::from_be_bytes(bytes)))
            }
            Kind::Applied(committed) => Outcome::Applied(committed_from(committed)),
            Kind::Duplicate(committed) => Outcome::Duplicate(committed_from(committed)),
            Kind::UnknownSession(_) => Outcome::UnknownSession,
            Kind::OutOfOrderExpected(expected) => Outcome::OutOfOrder {
                expected: RequestNumber::new(*expected),
            },
            Kind::Upgraded(position) => Outcome::Upgraded(Position::new(*position)),
            Kind::UpgradeRefusedCurrent(current) => Outcome::UpgradeRefused {
                current: StateMachineVersion::new(*current),
            },
            Kind::Recorded(_) => Outcome::Recorded,
        },
    )
}

pub(crate) fn write_answer_to(
    answer: &Result<Outcome, Attempt<ProposeError>>,
) -> proto::ForwardWriteResponse {
    use proto::forward_write_response::Result as Answer;
    let result = match answer {
        Ok(outcome) => match outcome_to(outcome) {
            Ok(outcome) => Answer::Outcome(outcome),
            // The entry was written; its outcome cannot be told.
            Err(_) => Answer::UnknownOutcome(proto::Empty {}),
        },
        Err(Attempt::NotPrimary(reason)) => Answer::NotPrimary(reason.clone()),
        Err(Attempt::Failed(ProposeError::Rejected(reason))) => Answer::Rejected(reason.clone()),
        Err(Attempt::Failed(_)) => Answer::UnknownOutcome(proto::Empty {}),
    };
    proto::ForwardWriteResponse {
        result: Some(result),
    }
}

pub(crate) fn write_answer_from(
    response: &proto::ForwardWriteResponse,
) -> Result<Result<Outcome, Attempt<ProposeError>>, Malformed> {
    use proto::forward_write_response::Result as Answer;
    Ok(
        match response.result.as_ref().ok_or_else(|| missing("result"))? {
            Answer::Outcome(outcome) => Ok(outcome_from(outcome)?),
            Answer::NotPrimary(reason) => Err(Attempt::NotPrimary(reason.clone())),
            Answer::UnknownOutcome(_) => Err(Attempt::Failed(ProposeError::UnknownOutcome)),
            Answer::Rejected(reason) => {
                Err(Attempt::Failed(ProposeError::Rejected(reason.clone())))
            }
        },
    )
}

pub(crate) fn read_answer_to(
    answer: &Result<ReadIndex, Attempt<ReadError>>,
) -> proto::ReadIndexResponse {
    use proto::read_index_response::Result as Answer;
    let result = match answer {
        Ok(index) => Answer::Index(proto::ReadIndex {
            primary: index.primary,
            noop: Some(log_id_to(&index.noop)),
            committed: opt_log_id_to(index.committed.as_ref()),
        }),
        Err(Attempt::NotPrimary(reason)) => Answer::NotPrimary(reason.clone()),
        Err(Attempt::Failed(ReadError::Rejected(reason))) => Answer::Rejected(reason.clone()),
        Err(Attempt::Failed(error)) => Answer::Rejected(error.to_string()),
    };
    proto::ReadIndexResponse {
        result: Some(result),
    }
}

pub(crate) fn read_answer_from(
    response: &proto::ReadIndexResponse,
) -> Result<Result<ReadIndex, Attempt<ReadError>>, Malformed> {
    use proto::read_index_response::Result as Answer;
    Ok(
        match response.result.as_ref().ok_or_else(|| missing("result"))? {
            Answer::Index(index) => Ok(ReadIndex {
                primary: index.primary,
                noop: log_id_from(index.noop.as_ref().ok_or_else(|| missing("noop"))?),
                committed: opt_log_id_from(index.committed.as_ref()),
            }),
            Answer::NotPrimary(reason) => Err(Attempt::NotPrimary(reason.clone())),
            Answer::Rejected(reason) => Err(Attempt::Failed(ReadError::Rejected(reason.clone()))),
        },
    )
}

pub(crate) fn transfer_request_to(
    request: &TransferLeaderRequest<TypeConfig>,
) -> proto::TransferLeaderRequest {
    proto::TransferLeaderRequest {
        from_leader: Some(vote_to(request.from_leader())),
        to: *request.to_node_id(),
        last_log_id: opt_log_id_to(request.last_log_id()),
    }
}

pub(crate) fn transfer_request_from(
    request: &proto::TransferLeaderRequest,
) -> Result<TransferLeaderRequest<TypeConfig>, Malformed> {
    Ok(TransferLeaderRequest::new(
        vote_from(request.from_leader.as_ref())?,
        request.to,
        opt_log_id_from(request.last_log_id.as_ref()),
    ))
}

pub(crate) fn transfer_response_to(
    response: &TransferLeaderResponse<TypeConfig>,
) -> proto::TransferLeaderResponse {
    use proto::transfer_leader_response::Result as Answer;
    let result = match response {
        Ok(()) => Answer::Accepted(proto::Empty {}),
        Err(TransferLeaderError::VoteChanged { expected, actual }) => {
            Answer::VoteChanged(proto::VoteMismatch {
                expected: Some(vote_to(expected)),
                actual: Some(vote_to(actual)),
            })
        }
        Err(TransferLeaderError::LogNotFlushed { expected, actual }) => {
            Answer::LogNotFlushed(proto::LogMismatch {
                expected: opt_log_id_to(expected.as_ref()),
                actual: opt_log_id_to(actual.as_ref()),
            })
        }
    };
    proto::TransferLeaderResponse {
        result: Some(result),
    }
}

pub(crate) fn transfer_response_from(
    response: &proto::TransferLeaderResponse,
) -> Result<TransferLeaderResponse<TypeConfig>, Malformed> {
    use proto::transfer_leader_response::Result as Answer;
    Ok(
        match response.result.as_ref().ok_or_else(|| missing("result"))? {
            Answer::Accepted(_) => Ok(()),
            Answer::VoteChanged(mismatch) => Err(TransferLeaderError::VoteChanged {
                expected: vote_from(mismatch.expected.as_ref())?,
                actual: vote_from(mismatch.actual.as_ref())?,
            }),
            Answer::LogNotFlushed(mismatch) => Err(TransferLeaderError::LogNotFlushed {
                expected: opt_log_id_from(mismatch.expected.as_ref()),
                actual: opt_log_id_from(mismatch.actual.as_ref()),
            }),
        },
    )
}

pub(crate) fn membership_change_to(change: &MembershipChange) -> proto::MembershipRequest {
    use proto::membership_request::Change;
    let change = match change {
        MembershipChange::AddFollower { node, address } => {
            Change::AddFollower(proto::AddFollower {
                node: *node,
                address: address.clone(),
            })
        }
        MembershipChange::Promote(node) => Change::Promote(*node),
        MembershipChange::Remove(node) => Change::Remove(*node),
        MembershipChange::TransferPrimary(node) => Change::TransferPrimary(*node),
    };
    proto::MembershipRequest {
        change: Some(change),
    }
}

pub(crate) fn membership_change_from(
    request: &proto::MembershipRequest,
) -> Result<MembershipChange, Malformed> {
    use proto::membership_request::Change;
    Ok(
        match request.change.as_ref().ok_or_else(|| missing("change"))? {
            Change::AddFollower(add) => MembershipChange::AddFollower {
                node: add.node,
                address: add.address.clone(),
            },
            Change::Promote(node) => MembershipChange::Promote(*node),
            Change::Remove(node) => MembershipChange::Remove(*node),
            Change::TransferPrimary(node) => MembershipChange::TransferPrimary(*node),
        },
    )
}

pub(crate) fn membership_answer_to(
    answer: &Result<(), Attempt<MembershipError>>,
) -> proto::MembershipResponse {
    use proto::membership_response::Result as Answer;
    let result = match answer {
        Ok(()) => Answer::Done(proto::Empty {}),
        Err(Attempt::NotPrimary(reason)) => Answer::NotPrimary(reason.clone()),
        Err(Attempt::Failed(MembershipError::Rejected(reason))) => Answer::Rejected(reason.clone()),
        Err(Attempt::Failed(MembershipError::IncompatibleVersion(detail))) => {
            Answer::IncompatibleVersion(detail.clone())
        }
        Err(Attempt::Failed(_)) => Answer::UnknownOutcome(proto::Empty {}),
    };
    proto::MembershipResponse {
        result: Some(result),
    }
}

pub(crate) fn membership_answer_from(
    response: &proto::MembershipResponse,
) -> Result<Result<(), Attempt<MembershipError>>, Malformed> {
    use proto::membership_response::Result as Answer;
    Ok(
        match response.result.as_ref().ok_or_else(|| missing("result"))? {
            Answer::Done(_) => Ok(()),
            Answer::NotPrimary(reason) => Err(Attempt::NotPrimary(reason.clone())),
            Answer::Rejected(reason) => {
                Err(Attempt::Failed(MembershipError::Rejected(reason.clone())))
            }
            Answer::UnknownOutcome(_) => Err(Attempt::Failed(MembershipError::UnknownOutcome)),
            Answer::IncompatibleVersion(detail) => Err(Attempt::Failed(
                MembershipError::IncompatibleVersion(detail.clone()),
            )),
        },
    )
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use openraft::BasicNode;

    use super::*;
    use crate::config::{Entry, Membership, Payload, Proposal};

    fn id(epoch: u64, position: u64) -> LogId {
        log_id(Epoch::new(epoch), Position::new(position))
    }

    fn vote(term: u64, node: u64, committed: bool) -> Vote {
        if committed {
            Vote::new_committed(term, node)
        } else {
            Vote::new(term, node)
        }
    }

    fn membership() -> Membership {
        let configs = vec![BTreeSet::from([1, 2, 3])];
        let nodes: BTreeMap<u64, BasicNode> = (1..=3)
            .map(|node| (node, BasicNode::new(format!("10.0.0.{node}:7000"))))
            .collect();
        Membership::new(configs, nodes).unwrap()
    }

    #[test]
    fn votes_round_trip() {
        for original in [vote(0, 1, false), vote(7, 3, true)] {
            assert_eq!(vote_from(Some(&vote_to(&original))).unwrap(), original);
        }
        let mut request = VoteRequest::new(vote(4, 2, false), Some(id(3, 17)));
        request.leadership_transfer_from = Some(vote(3, 1, true));
        let back = vote_request_from(&vote_request_to(&request)).unwrap();
        assert_eq!(back, request);
        let response = VoteResponse::new(vote(4, 2, true), None, true);
        assert_eq!(
            vote_response_from(&vote_response_to(&response)).unwrap(),
            response
        );
    }

    #[test]
    fn append_requests_round_trip_with_every_kind_of_entry() {
        let entries: Vec<Entry> = vec![
            Entry {
                log_id: id(1, 0),
                payload: Payload::Membership(membership()),
            },
            Entry {
                log_id: id(1, 1),
                payload: Payload::Blank,
            },
            Entry {
                log_id: id(1, 2),
                payload: Payload::Normal(Proposal {
                    consensus_time: ConsensusTime::from_unix_nanos(42),
                    kind: EntryKind::Command {
                        session: SessionId::new(9),
                        request: RequestNumber::new(1),
                        command: b"pay".to_vec(),
                    },
                }),
            },
        ];
        let request = AppendEntriesRequest {
            vote: vote(1, 1, true),
            prev_log_id: None,
            entries,
            leader_commit: Some(id(1, 1)),
        };
        let wire = append_request_to(&request).unwrap();
        assert_eq!(wire.entries.len(), 3);
        let back = append_request_from(wire).unwrap();
        assert_eq!(back.vote, request.vote);
        assert_eq!(back.prev_log_id, request.prev_log_id);
        assert_eq!(back.leader_commit, request.leader_commit);
        assert_eq!(back.entries, request.entries);
    }

    #[test]
    fn append_results_round_trip() {
        let results: Vec<AppendResult<TypeConfig>> = vec![
            Ok(None),
            Ok(Some(id(2, 9))),
            Err(AppendError::Conflict {
                log_id: id(2, 5),
                hint: None,
            }),
            Err(AppendError::Conflict {
                log_id: id(2, 5),
                hint: Some(ConflictHint::new(vec![id(1, 3), id(2, 4)])),
            }),
            Err(AppendError::HigherVote(vote(3, 2, false))),
        ];
        for result in results {
            assert_eq!(
                append_result_from(&append_result_to(&result)).unwrap(),
                result
            );
        }
    }

    #[test]
    fn snapshot_metadata_round_trips() {
        let meta = SnapshotMeta {
            last_log_id: Some(id(2, 40)),
            last_membership: StoredMembership::new(Some(id(1, 0)), membership()),
        };
        let wire = snapshot_meta_to(&vote(2, 1, true), &meta);
        let (back_vote, back_meta) = snapshot_meta_from(&wire).unwrap();
        assert_eq!(back_vote, vote(2, 1, true));
        assert_eq!(back_meta, meta);
        let response = SnapshotResponse::new(vote(2, 1, true));
        assert_eq!(
            snapshot_response_from(&snapshot_response_to(&response)).unwrap(),
            response
        );
    }

    #[test]
    fn forwarded_writes_round_trip_and_only_client_entries_are_forwarded() {
        for kind in [
            EntryKind::OpenSession,
            EntryKind::Upgrade(StateMachineVersion::new(2)),
            EntryKind::Command {
                session: SessionId::new(u128::MAX),
                request: RequestNumber::new(3),
                command: vec![0, 1, 2],
            },
        ] {
            let wire = entry_kind_to(kind.clone()).unwrap();
            assert_eq!(entry_kind_from(&wire).unwrap(), kind);
        }
        let blank = entry_kind_to(EntryKind::Blank).unwrap();
        assert!(entry_kind_from(&blank).is_err());
    }

    #[test]
    fn outcomes_and_answers_round_trip() {
        let committed = Committed::new(Position::new(5), b"ok".to_vec());
        let outcomes = [
            Outcome::SessionOpened(SessionId::new(u128::MAX - 1)),
            Outcome::Applied(committed.clone()),
            Outcome::Duplicate(committed),
            Outcome::UnknownSession,
            Outcome::OutOfOrder {
                expected: RequestNumber::new(4),
            },
            Outcome::Upgraded(Position::new(8)),
            Outcome::UpgradeRefused {
                current: StateMachineVersion::new(3),
            },
            Outcome::Recorded,
        ];
        for outcome in outcomes {
            assert_eq!(
                outcome_from(&outcome_to(&outcome).unwrap()).unwrap(),
                outcome
            );
        }

        let writes: Vec<Result<Outcome, Attempt<ProposeError>>> = vec![
            Ok(Outcome::Recorded),
            Err(Attempt::NotPrimary("no".into())),
            Err(Attempt::Failed(ProposeError::UnknownOutcome)),
            Err(Attempt::Failed(ProposeError::Rejected("full".into()))),
        ];
        for answer in writes {
            let back = write_answer_from(&write_answer_to(&answer)).unwrap();
            assert_eq!(format!("{back:?}"), format!("{answer:?}"));
        }

        let reads: Vec<Result<ReadIndex, Attempt<ReadError>>> = vec![
            Ok(ReadIndex {
                primary: 2,
                noop: id(3, 10),
                committed: Some(id(3, 12)),
            }),
            Ok(ReadIndex {
                primary: 1,
                noop: id(1, 1),
                committed: None,
            }),
            Err(Attempt::NotPrimary("no".into())),
            Err(Attempt::Failed(ReadError::Rejected("no quorum".into()))),
        ];
        for answer in reads {
            let back = read_answer_from(&read_answer_to(&answer)).unwrap();
            assert_eq!(format!("{back:?}"), format!("{answer:?}"));
        }
    }

    #[test]
    fn a_corrupted_entry_is_refused() {
        let request = AppendEntriesRequest::<TypeConfig> {
            vote: vote(1, 1, true),
            prev_log_id: None,
            entries: vec![Entry {
                log_id: id(1, 1),
                payload: Payload::Blank,
            }],
            leader_commit: None,
        };
        let mut wire = append_request_to(&request).unwrap();
        let middle = wire.entries[0].len() / 2;
        wire.entries[0][middle] ^= 1;
        assert!(append_request_from(wire).is_err());
    }

    #[test]
    fn transfers_and_membership_changes_round_trip() {
        let request = TransferLeaderRequest::new(vote(3, 1, true), 2, Some(id(3, 30)));
        let back = transfer_request_from(&transfer_request_to(&request)).unwrap();
        assert_eq!(back.from_leader(), request.from_leader());
        assert_eq!(back.to_node_id(), request.to_node_id());
        assert_eq!(back.last_log_id(), request.last_log_id());

        let responses: Vec<TransferLeaderResponse<TypeConfig>> = vec![
            Ok(()),
            Err(TransferLeaderError::VoteChanged {
                expected: vote(3, 1, true),
                actual: vote(4, 2, false),
            }),
            Err(TransferLeaderError::LogNotFlushed {
                expected: Some(id(3, 30)),
                actual: None,
            }),
        ];
        for response in responses {
            assert_eq!(
                transfer_response_from(&transfer_response_to(&response)).unwrap(),
                response
            );
        }

        for change in [
            MembershipChange::AddFollower {
                node: 4,
                address: "10.0.0.4:7000".into(),
            },
            MembershipChange::Promote(4),
            MembershipChange::Remove(2),
            MembershipChange::TransferPrimary(3),
        ] {
            assert_eq!(
                membership_change_from(&membership_change_to(&change)).unwrap(),
                change
            );
        }

        let answers: Vec<Result<(), Attempt<MembershipError>>> = vec![
            Ok(()),
            Err(Attempt::NotPrimary("no".into())),
            Err(Attempt::Failed(MembershipError::Rejected("busy".into()))),
            Err(Attempt::Failed(MembershipError::UnknownOutcome)),
            Err(Attempt::Failed(MembershipError::IncompatibleVersion(
                "v2".into(),
            ))),
        ];
        for answer in answers {
            let back = membership_answer_from(&membership_answer_to(&answer)).unwrap();
            assert_eq!(format!("{back:?}"), format!("{answer:?}"));
        }
    }
}
