//! Runs the simulation over a range of seeds, and checks that a seed
//! always gives the same run.

use czuk_log_sim::{Config, run};

/// Runs `seeds` for 300 steps each. Twenty seeds in four tests, so that
/// the test harness runs them in parallel.
fn keep_every_guarantee(seeds: std::ops::RangeInclusive<u64>) {
    for seed in seeds {
        let report = run(Config::new(seed, 300)).unwrap_or_else(|violation| {
            panic!("{violation}\n{}", violation.trace.join("\n"));
        });
        assert!(report.acknowledged > 0, "seed {seed}: nothing acknowledged");
        assert!(report.faults > 0, "seed {seed}: no fault injected");
    }
}

#[test]
fn seeds_1_to_5_keep_every_guarantee() {
    keep_every_guarantee(1..=5);
}

#[test]
fn seeds_6_to_10_keep_every_guarantee() {
    keep_every_guarantee(6..=10);
}

#[test]
fn seeds_11_to_15_keep_every_guarantee() {
    keep_every_guarantee(11..=15);
}

#[test]
fn seeds_16_to_20_keep_every_guarantee() {
    keep_every_guarantee(16..=20);
}

#[test]
fn the_same_seed_gives_the_same_run() {
    for seed in [3, 11, 42] {
        let first = run(Config::new(seed, 300)).expect("first run");
        let second = run(Config::new(seed, 300)).expect("second run");
        assert_eq!(first.trace, second.trace, "seed {seed}");
        assert_eq!(first.trace_hash, second.trace_hash);
    }
}

#[test]
fn different_seeds_give_different_runs() {
    let first = run(Config::new(1, 100)).expect("seed 1");
    let second = run(Config::new(2, 100)).expect("seed 2");
    assert_ne!(first.trace_hash, second.trace_hash);
}
