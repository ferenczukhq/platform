//! Checks the guarantees of `czuk-log` against what the clients observed
//! and what every member applied.

use std::collections::BTreeMap;

use czuk_log_conformance::Applied;

use crate::workload::{Observations, describe};

/// Checks the final histories of all members, in node order, against the
/// observations. Returns the first broken guarantee.
pub(crate) fn check(
    histories: &[(u64, Vec<Applied>)],
    observations: &Observations,
) -> Result<(), String> {
    let Some((first_node, history)) = histories.first() else {
        return Err("no member to check".into());
    };

    // G2: every member applied the same commands at the same positions,
    // with the same consensus time.
    for (node, other) in &histories[1..] {
        if other != history {
            return Err(format!(
                "members {first_node} and {node} applied different histories \
                 ({} and {} commands)",
                history.len(),
                other.len()
            ));
        }
    }

    // Positions increase and consensus time never decreases.
    for pair in history.windows(2) {
        if pair[1].position <= pair[0].position {
            return Err(format!(
                "position {} follows position {}",
                pair[1].position.get(),
                pair[0].position.get()
            ));
        }
        if pair[1].consensus_time < pair[0].consensus_time {
            return Err(format!(
                "consensus time decreases at position {}",
                pair[1].position.get()
            ));
        }
    }

    // Every command is applied at most once (G3).
    let mut positions = BTreeMap::new();
    for applied in history {
        if let Some(earlier) = positions.insert(applied.command.as_slice(), applied.position) {
            return Err(format!(
                "command {} applied twice, at {} and {}",
                describe(&applied.command),
                earlier.get(),
                applied.position.get()
            ));
        }
    }

    // Every acknowledged command is applied, at the position acknowledged
    // (G1, G3).
    for (command, position) in &observations.acknowledged {
        match positions.get(command.as_slice()) {
            Some(applied) if applied == position => {}
            Some(applied) => {
                return Err(format!(
                    "command {} acknowledged at {} but applied at {}",
                    describe(command),
                    position.get(),
                    applied.get()
                ));
            }
            None => {
                return Err(format!(
                    "command {} acknowledged at {} but not applied",
                    describe(command),
                    position.get()
                ));
            }
        }
    }

    // A command refused with a definite `Rejected` is never applied.
    for command in &observations.rejected {
        if let Some(position) = positions.get(command.as_slice()) {
            return Err(format!(
                "command {} was rejected but applied at {}",
                describe(command),
                position.get()
            ));
        }
    }

    // A read returns a prefix of the history that holds every command
    // acknowledged before it started (G4).
    let commands: Vec<&[u8]> = history.iter().map(|a| a.command.as_slice()).collect();
    for (index, read) in observations.reads.iter().enumerate() {
        let prefix = commands.get(..read.commands.len());
        if prefix.is_none_or(|prefix| !prefix.iter().eq(read.commands.iter())) {
            return Err(format!(
                "read {index} ({} commands) is not a prefix of the history",
                read.commands.len()
            ));
        }
        for (command, _) in &observations.acknowledged[..read.acknowledged_before] {
            if !read.commands.contains(command) {
                return Err(format!(
                    "read {index} misses command {}, acknowledged before it",
                    describe(command)
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use czuk_log::{ConsensusTime, Position, StateMachineVersion};

    use super::*;
    use crate::workload::{ObservedRead, command};

    fn applied(position: u64, time: u64, cmd: Vec<u8>) -> Applied {
        Applied {
            position: Position::new(position),
            consensus_time: ConsensusTime::from_unix_nanos(time),
            state_machine_version: StateMachineVersion::new(1),
            command: cmd,
        }
    }

    fn history() -> Vec<Applied> {
        vec![
            applied(2, 10, command(1, 1)),
            applied(3, 10, command(2, 1)),
            applied(5, 11, command(1, 2)),
        ]
    }

    fn observed() -> Observations {
        Observations {
            acknowledged: vec![
                (command(1, 1), Position::new(2)),
                (command(1, 2), Position::new(5)),
            ],
            abandoned: Vec::new(),
            rejected: vec![command(3, 1)],
            reads: vec![ObservedRead {
                acknowledged_before: 1,
                commands: vec![command(1, 1), command(2, 1)],
            }],
        }
    }

    #[test]
    fn a_correct_run_passes() {
        check(&[(1, history()), (2, history())], &observed()).unwrap();
    }

    #[test]
    fn diverging_members_are_reported() {
        let mut other = history();
        other.pop();
        let error = check(&[(1, history()), (2, other)], &observed()).unwrap_err();
        assert!(error.contains("different histories"), "{error}");
    }

    #[test]
    fn a_duplicate_command_is_reported() {
        let mut duplicated = history();
        duplicated.push(applied(6, 12, command(1, 2)));
        let error = check(&[(1, duplicated)], &observed()).unwrap_err();
        assert!(error.contains("applied twice"), "{error}");
    }

    #[test]
    fn a_lost_acknowledged_command_is_reported() {
        let mut observations = observed();
        observations
            .acknowledged
            .push((command(3, 1), Position::new(9)));
        let error = check(&[(1, history())], &observations).unwrap_err();
        assert!(error.contains("not applied"), "{error}");
    }

    #[test]
    fn a_wrong_acknowledged_position_is_reported() {
        let mut observations = observed();
        observations.acknowledged[1].1 = Position::new(4);
        let error = check(&[(1, history())], &observations).unwrap_err();
        assert!(error.contains("but applied at"), "{error}");
    }

    #[test]
    fn a_rejected_command_that_was_applied_is_reported() {
        let mut observations = observed();
        observations.rejected.push(command(2, 1));
        let error = check(&[(1, history())], &observations).unwrap_err();
        assert!(error.contains("rejected but applied"), "{error}");
    }

    #[test]
    fn time_going_back_is_reported() {
        let mut history = history();
        history[2].consensus_time = ConsensusTime::from_unix_nanos(9);
        let error = check(&[(1, history)], &observed()).unwrap_err();
        assert!(error.contains("consensus time decreases"), "{error}");
    }

    #[test]
    fn a_stale_read_is_reported() {
        let mut observations = observed();
        observations.reads[0].acknowledged_before = 2;
        let error = check(&[(1, history())], &observations).unwrap_err();
        assert!(error.contains("misses command"), "{error}");
    }

    #[test]
    fn a_read_that_is_not_a_prefix_is_reported() {
        let mut observations = observed();
        observations.reads[0].commands.swap(0, 1);
        let error = check(&[(1, history())], &observations).unwrap_err();
        assert!(error.contains("not a prefix"), "{error}");
    }
}
