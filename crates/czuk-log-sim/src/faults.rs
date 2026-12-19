//! Faults the simulation injects, drawn from its seed.

use std::time::Duration;

use crate::rng::SimRng;

/// One fault, or the end of one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    /// Cut a member off from the others.
    Isolate(u64),
    /// Reconnect every member.
    Heal,
    /// Lose and delay messages between members.
    Unreliable {
        loss_permille: u16,
        max_delay: Duration,
    },
    /// Deliver every message again, without delay.
    Reliable,
    /// Stop a member; its disk survives.
    Crash(u64),
    /// Start a crashed member again from its disk.
    Restart(u64),
    /// Let time pass with no client activity.
    Advance(Duration),
}

/// Chooses faults so that at most one member is crashed and at most one
/// is isolated at a time.
#[derive(Debug)]
pub(crate) struct FaultPlan {
    nodes: u64,
    isolated: Option<u64>,
    crashed: Option<u64>,
    unreliable: bool,
}

impl FaultPlan {
    pub(crate) fn new(nodes: u64) -> Self {
        Self {
            nodes,
            isolated: None,
            crashed: None,
            unreliable: false,
        }
    }

    /// The crashed member, if any.
    pub(crate) fn crashed(&self) -> Option<u64> {
        self.crashed
    }

    /// The next fault.
    pub(crate) fn next(&mut self, rng: &mut SimRng) -> Fault {
        let node = 1 + rng.below(self.nodes);
        let fault = match rng.below(6) {
            0 => match self.isolated {
                None => Fault::Isolate(node),
                Some(_) => Fault::Heal,
            },
            1 => {
                if self.unreliable {
                    Fault::Reliable
                } else {
                    Fault::Unreliable {
                        loss_permille: u16::try_from(rng.below(200)).unwrap_or(0),
                        max_delay: Duration::from_millis(rng.below(100)),
                    }
                }
            }
            2 | 3 => match self.crashed {
                None => Fault::Crash(node),
                Some(crashed) => Fault::Restart(crashed),
            },
            4 => Fault::Heal,
            _ => Fault::Advance(Duration::from_secs(5 + rng.below(26))),
        };
        self.record(fault);
        fault
    }

    /// Updates the plan after `fault`, whether chosen here or not.
    pub(crate) fn record(&mut self, fault: Fault) {
        match fault {
            Fault::Isolate(node) => self.isolated = Some(node),
            Fault::Heal => self.isolated = None,
            Fault::Unreliable { .. } => self.unreliable = true,
            Fault::Reliable => self.unreliable = false,
            Fault::Crash(node) => self.crashed = Some(node),
            Fault::Restart(_) => self.crashed = None,
            Fault::Advance(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn at_most_one_member_is_crashed_or_isolated() {
        let mut rng = SimRng::new(7);
        let mut plan = FaultPlan::new(3);
        let (mut crashed, mut isolated) = (None, None);
        for _ in 0..10_000 {
            match plan.next(&mut rng) {
                Fault::Crash(node) => {
                    assert_eq!(crashed, None);
                    crashed = Some(node);
                }
                Fault::Restart(node) => {
                    assert_eq!(crashed, Some(node));
                    crashed = None;
                }
                Fault::Isolate(node) => {
                    assert_eq!(isolated, None);
                    isolated = Some(node);
                }
                Fault::Heal => isolated = None,
                _ => {}
            }
        }
    }
}
