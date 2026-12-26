// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use crate::server_config::{ConnectionArgs, ResolvedConnection};
use anyhow::{bail, Context, Result};
use clap::{CommandFactory, Parser, Subcommand};
use std::io::{IsTerminal, Read};

/// Public client commands. Runtime and administrative commands live in Enterprise.
#[derive(Parser, Debug)]
#[command(
    name = "lancedb",
    version,
    about = "LanceDB command-line client",
    args_conflicts_with_subcommands = true
)]
pub struct Args {
    #[command(subcommand)]
    pub command: Option<Commands>,
    /// SQL options used when no subcommand is given. These are local to the
    /// default SQL invocation, so other subcommands use their own options.
    #[command(flatten)]
    pub sql: SqlArgs,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Manage OAuth login and cached interactive sessions
    Auth(crate::auth::AuthArgs),
    /// Manage connection profiles
    Profile(crate::profile::ProfileArgs),
    /// Run SQL or open an interactive shell against a remote server
    Sql(SqlArgs),
}

#[derive(clap::Args, Debug)]
pub struct SqlArgs {
    #[command(flatten)]
    pub connection: ConnectionArgs,
    /// Execute one SQL statement and exit
    ///
    /// The text is sent as a single statement. To run several, use -f.
    // SQL can start with a `--` comment, which is not another option.
    #[arg(
        short = 'c',
        long = "command",
        conflicts_with = "file",
        allow_hyphen_values = true
    )]
    pub command_string: Option<String>,
    /// Execute SQL commands from a file and exit; `-` reads standard input
    ///
    /// Statements run in order, and execution stops at the first one that fails.
    /// Without -c or -f, SQL piped to standard input runs the same way, and the
    /// interactive shell opens only when standard input is a terminal.
    #[arg(short = 'f', long)]
    pub file: Option<String>,
    /// Output format: table, csv, json, ndjson
    #[arg(long, default_value = "table", value_parser = parse_output_format)]
    pub format: String,
}

fn parse_output_format(raw: &str) -> std::result::Result<String, String> {
    raw.parse::<crate::formatter::OutputFormat>()
        .map(|_| raw.to_owned())
        .map_err(|err| err.to_string())
}

const SQL_ENDPOINT_HELP: &str = "No Flight SQL endpoint is configured. Use --sql-server-url, \
    select a profile with sql_server_url, or use --profile local for localhost.";

pub async fn run_sql(args: SqlArgs) -> Result<()> {
    let connection = args.connection.resolve_sql()?.context(SQL_ENDPOINT_HELP)?;
    run_sql_with_connection(args, connection).await
}

/// Where the SQL for one invocation comes from.
#[derive(Debug, PartialEq, Eq)]
enum SqlInput {
    /// `-c`: one statement or metacommand.
    Command(String),
    /// `-f PATH`.
    File(String),
    /// `-f -`, or SQL piped in without `-c` or `-f`.
    Stdin,
    /// The interactive shell: no `-c` or `-f`, and standard input is a terminal.
    Shell,
}

impl SqlInput {
    /// Piped input runs as a script rather than in the shell. The shell runs a
    /// statement only when it sees `;`, so it would drop a final statement
    /// without one and still exit 0.
    fn select(args: &SqlArgs, stdin_is_terminal: bool) -> Self {
        match (&args.command_string, args.file.as_deref()) {
            (Some(sql), _) => Self::Command(sql.clone()),
            (None, Some("-")) => Self::Stdin,
            (None, Some(path)) => Self::File(path.to_string()),
            (None, None) if stdin_is_terminal => Self::Shell,
            (None, None) => Self::Stdin,
        }
    }
}

/// Whether a bare `lancedb` with no endpoint has nothing to run, so printing
/// usage is the right answer. Piped SQL that cannot run must fail instead of
/// printing usage and exiting 0; empty piped input, as from `/dev/null`, still
/// gets usage.
fn nothing_to_run(args: &SqlArgs) -> Result<bool> {
    match SqlInput::select(args, std::io::stdin().is_terminal()) {
        SqlInput::Shell => Ok(true),
        SqlInput::Stdin if args.file.is_none() => {
            let mut input = String::new();
            std::io::stdin()
                .read_to_string(&mut input)
                .context("Failed to read SQL from standard input")?;
            Ok(input.trim().is_empty())
        }
        _ => Ok(false),
    }
}

async fn run_sql_with_connection(args: SqlArgs, connection: ResolvedConnection) -> Result<()> {
    if let Some(notice) = connection.replaced_url_notice() {
        eprintln!("{notice}");
    }
    let script = match SqlInput::select(&args, std::io::stdin().is_terminal()) {
        SqlInput::Command(sql) => {
            return crate::client::run_client_command_with_writer(
                &connection,
                sql,
                args.format,
                None,
            )
            .await
            .map_err(|error| crate::client::explain_error(error, &connection));
        }
        SqlInput::Shell => {
            return crate::client::run_client_with_format(&connection, args.format, None).await
        }
        SqlInput::File(path) => std::fs::read_to_string(&path)
            .with_context(|| format!("Failed to read SQL file '{path}'"))?,
        SqlInput::Stdin => {
            let mut script = String::new();
            std::io::stdin()
                .read_to_string(&mut script)
                .context("Failed to read SQL from standard input")?;
            script
        }
    };
    crate::client::run_client_script_with_writer(&connection, script, args.format, None)
        .await
        .map_err(|error| crate::client::explain_error(error, &connection))
}

pub async fn run(args: Args) -> Result<()> {
    match args.command {
        None => match args.sql.connection.resolve_sql()? {
            Some(connection) => run_sql_with_connection(args.sql, connection).await,
            None if args.sql.connection.profile.is_none() && nothing_to_run(&args.sql)? => {
                println!("{SQL_ENDPOINT_HELP}\n");
                Args::command().print_help()?;
                println!();
                Ok(())
            }
            None => bail!(SQL_ENDPOINT_HELP),
        },
        Some(Commands::Auth(args)) => crate::auth::run(args, None).await,
        Some(Commands::Profile(args)) => crate::profile::run_profile_command(args).await,
        Some(Commands::Sql(args)) => run_sql(args).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn piped_input_runs_as_a_script_and_a_terminal_opens_the_shell() {
        let parse = |args: &[&str]| Args::try_parse_from(args).unwrap().sql;
        let no_input = parse(&["lancedb"]);
        assert_eq!(SqlInput::select(&no_input, true), SqlInput::Shell);
        assert_eq!(SqlInput::select(&no_input, false), SqlInput::Stdin);

        for terminal in [true, false] {
            assert_eq!(
                SqlInput::select(&parse(&["lancedb", "-c", "SELECT 1"]), terminal),
                SqlInput::Command("SELECT 1".into())
            );
            assert_eq!(
                SqlInput::select(&parse(&["lancedb", "-f", "q.sql"]), terminal),
                SqlInput::File("q.sql".into())
            );
            assert_eq!(
                SqlInput::select(&parse(&["lancedb", "-f", "-"]), terminal),
                SqlInput::Stdin
            );
        }
    }
    #[test]
    fn sql_is_the_default_command() {
        let args = Args::try_parse_from(["lancedb"]).unwrap();
        assert!(args.command.is_none());
        assert_eq!(args.sql.format, "table");
        assert!(args.sql.command_string.is_none());
        assert!(args.sql.file.is_none());
        assert!(matches!(
            Args::try_parse_from(["lancedb", "sql"]).unwrap().command,
            Some(Commands::Sql(_))
        ));
        let args = Args::try_parse_from([
            "lancedb",
            "--profile",
            "production",
            "--command",
            "SELECT 1",
            "--format",
            "json",
        ])
        .unwrap();
        assert!(args.command.is_none());
        assert_eq!(args.sql.connection.profile.as_deref(), Some("production"));
        assert_eq!(args.sql.command_string.as_deref(), Some("SELECT 1"));
        assert_eq!(args.sql.format, "json");
        let args = Args::try_parse_from(["lancedb", "--file", "queries.sql"]).unwrap();
        assert_eq!(args.sql.file.as_deref(), Some("queries.sql"));
    }

    #[test]
    fn default_sql_options_do_not_apply_to_subcommands() {
        for args in [
            vec!["lancedb", "--format", "json", "profile", "list"],
            vec!["lancedb", "--profile", "production", "profile", "list"],
            vec!["lancedb", "--command", "SELECT 1", "profile", "list"],
            vec!["lancedb", "profile", "list", "--command", "SELECT 1"],
            vec!["lancedb", "profile", "list", "--file", "queries.sql"],
            vec!["lancedb", "-c", "SELECT 1", "-f", "query.sql"],
            vec!["lancedb", "sql", "-c", "SELECT 1", "-f", "query.sql"],
        ] {
            assert!(Args::try_parse_from(&args).is_err(), "{args:?}");
        }
        assert!(Args::try_parse_from(["lancedb", "profile", "list"]).is_ok());
    }

    #[test]
    fn invalid_output_format_is_rejected_by_cli_parser() {
        for args in [
            vec!["lancedb", "--format", "yaml"],
            vec!["lancedb", "sql", "--format", "bogus"],
        ] {
            assert!(Args::try_parse_from(&args).is_err(), "{args:?}");
        }
        for valid in ["table", "csv", "json", "ndjson"] {
            assert!(
                Args::try_parse_from(["lancedb", "--format", valid]).is_ok(),
                "{valid}"
            );
            assert!(
                Args::try_parse_from(["lancedb", "sql", "--format", valid]).is_ok(),
                "{valid}"
            );
        }
    }

    #[test]
    fn excluded_commands_are_rejected() {
        for command in [
            "server",
            "admin",
            "bench",
            "service",
            "pe",
            "agent",
            "management",
            "preflight",
            "run",
            "function-worker",
            "job",
            "acl",
            "load",
        ] {
            assert!(
                Args::try_parse_from(["lancedb", command]).is_err(),
                "{command}"
            );
        }
    }
}
