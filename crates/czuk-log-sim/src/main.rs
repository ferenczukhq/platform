//! Runs one simulation: `czuk-log-sim [--seed N] [--steps N] [--trace]`.

use std::process::ExitCode;

use czuk_log_sim::{Config, run};

fn main() -> ExitCode {
    let mut config = Config::new(42, 1_000);
    let mut trace = false;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let value = match arg.as_str() {
            "--seed" | "--steps" => args.next().and_then(|v| v.parse::<u64>().ok()),
            "--trace" => {
                trace = true;
                continue;
            }
            _ => None,
        };
        match (arg.as_str(), value) {
            ("--seed", Some(seed)) => config.seed = seed,
            ("--steps", Some(steps)) => config.steps = steps,
            _ => {
                eprintln!("usage: czuk-log-sim [--seed N] [--steps N] [--trace]");
                return ExitCode::from(2);
            }
        }
    }

    match run(config) {
        Ok(report) => {
            if trace {
                for line in &report.trace {
                    println!("{line}");
                }
            }
            println!(
                "seed {}: ok, {} steps, {} faults, {} acknowledged, {} reads, \
                 {} applied, trace {:016x}",
                report.seed,
                config.steps,
                report.faults,
                report.acknowledged,
                report.reads,
                report.applied,
                report.trace_hash
            );
            ExitCode::SUCCESS
        }
        Err(violation) => {
            for line in &violation.trace {
                eprintln!("{line}");
            }
            eprintln!("{violation}");
            ExitCode::FAILURE
        }
    }
}
