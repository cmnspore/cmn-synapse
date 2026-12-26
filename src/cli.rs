//! Closed-world command-line registry for the service binary.

use agent_first_data::OutputFormat;
use agent_first_data::cli::{
    ArgSpec, BuiltCliSpec, CliEmitter, CliHandler, CliMain, CliSpec, CliSpecError, CliStop,
    Combination, CommandSpec, OutputSpec, OutputTo, PreparedCli, ResolvedInvocation,
    build_afdata_cli,
};
use std::process::ExitCode;

#[derive(Debug)]
pub struct Args {
    pub config: String,
    pub rebuild_search: bool,
}

fn service_output() -> OutputSpec {
    // The service's config owns its long-running log format; the CLI registry
    // owns stream redirection and otherwise preserves those bytes.
    OutputSpec::raw().file_sinks(["stdout", "stderr"])
}

fn lifecycle_output() -> OutputSpec {
    OutputSpec::protocol(
        ["json", "yaml", "plain"],
        ["split", "stdout", "stderr"],
        "json",
        "split",
    )
    .file_sinks(["stdout", "stderr"])
}

fn cli_spec() -> Result<BuiltCliSpec, CliSpecError> {
    let mut spec = CliSpec::new("synapse", env!("CARGO_PKG_VERSION"))
        .display_name(env!("DISPLAY_NAME"))
        .about(env!("CARGO_PKG_DESCRIPTION"))
        .lifecycle_output(lifecycle_output())
        .command(
            CommandSpec::root()
                .about("Run the indexer or rebuild its search vectors")
                .arg(
                    ArgSpec::option("--config", "PATH")
                        .nonempty()
                        .default("config.yml")
                        .about("Configuration file path"),
                )
                .arg(ArgSpec::flag("--rebuild-search").about(
                    "Rebuild the search vector index from storage, then exit; requires the \
                         ruvector feature and a running embedding server",
                ))
                .combination(
                    Combination::new("serve")
                        .action("serve")
                        .about("Run the federated indexer services")
                        .optional(["config"])
                        .output(service_output()),
                )
                .combination(
                    Combination::new("rebuild-search")
                        .action("rebuild_search")
                        .about("Re-embed every stored spore and exit")
                        .required(["rebuild_search"])
                        .optional(["config"])
                        .output(service_output()),
                ),
        );
    if let Some(build) = Some(env!("GIT_SHA")).filter(|sha| *sha != "unknown") {
        spec = spec.build_id(build);
    }
    build_afdata_cli(spec)
}

fn config_of(invocation: &ResolvedInvocation) -> Result<String, CliStop> {
    Ok(invocation
        .optional_text("config")?
        .unwrap_or("config.yml")
        .to_string())
}

fn serve_args(invocation: &ResolvedInvocation) -> Result<Args, CliStop> {
    Ok(Args {
        config: config_of(invocation)?,
        rebuild_search: false,
    })
}

fn rebuild_search_args(invocation: &ResolvedInvocation) -> Result<Args, CliStop> {
    Ok(Args {
        config: config_of(invocation)?,
        rebuild_search: invocation.flag("rebuild_search")?,
    })
}

fn actions() -> [(&'static str, CliHandler<Args>); 2] {
    [
        ("serve", serve_args),
        ("rebuild_search", rebuild_search_args),
    ]
}

/// Resolve argv before the service performs configuration, secret, or network
/// I/O. Help, version, docs and every argv or handler refusal complete here as
/// an exit code; otherwise the returned handle keeps any `--stdout-file` /
/// `--stderr-file` redirect installed until it drops.
pub fn prepare() -> Result<PreparedCli<Args>, ExitCode> {
    CliMain::new(cli_spec(), |_| actions()).prepare(std::env::args_os())
}

/// Emit one strict terminal domain error after argv resolution has succeeded.
pub fn emit_domain_error(code: &str, message: &str, hint: &str) -> ExitCode {
    let event = match agent_first_data::json_error(code, message)
        .hint(hint)
        .build()
    {
        Ok(event) => event,
        Err(_) => return ExitCode::from(4),
    };
    let mut emitter = CliEmitter::from_output_to(OutputTo::Stderr, OutputFormat::Json);
    ExitCode::from(emitter.finish(event, 1))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;
    use agent_first_data::cli::{CLI_HELP_SCHEMA, CliOutcome, render_cli_reference};

    #[test]
    fn every_registered_shape_resolves_and_dispatches() {
        let cli = cli_spec().unwrap();
        let app = cli.bind_actions(actions()).unwrap();
        // Each maintenance shape must carry its action through to the args.
        let mut modes: Vec<(String, bool)> = app
            .call_every_combination()
            .into_iter()
            .map(|(combination, args)| {
                let args = args.unwrap();
                (combination, args.rebuild_search)
            })
            .collect();
        modes.sort();
        assert_eq!(
            modes,
            [
                ("rebuild-search".to_string(), true),
                ("serve".to_string(), false),
            ]
        );
    }

    #[test]
    fn help_exposes_all_legal_shapes_in_one_round_trip() {
        let cli = cli_spec().unwrap();
        let CliOutcome::Help(help) = cli.resolve_from(["synapse", "--help"]).unwrap() else {
            panic!("expected help");
        };
        assert_eq!(help.model().schema, CLI_HELP_SCHEMA);
        assert_eq!(help.model().shapes.len(), 2);
        assert!(
            help.model()
                .shapes
                .iter()
                .any(|shape| shape.usage.contains("--rebuild-search"))
        );
        assert!(render_cli_reference(&cli).contains("rebuild-search"));
    }
}
