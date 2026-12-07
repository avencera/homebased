use std::process::ExitCode;

use clap::Parser;
use homebased::cli::{Cli, Command, daemon::DaemonCommand, guide};

fn main() -> ExitCode {
    if let Err(err) = install_hooks() {
        eprintln!("failed to install error hooks: {err}");
        return ExitCode::from(1);
    }
    init_tracing();
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => {
            // clap already wrote its own message
            let _ = err.print();
            guide::hint_unknown_command(&err, std::env::args_os());
            let code = u8::try_from(err.exit_code()).unwrap_or(2);
            return ExitCode::from(code);
        }
    };
    build_runtime(&cli)
        .map(|rt| rt.block_on(homebased::cli::run()))
        .unwrap_or_else(|err| {
            eprintln!("failed to start tokio: {err}");
            ExitCode::from(1)
        })
}

/// Only the long-running daemon server needs a multi-threaded Tokio worker pool;
/// CLI commands and `task-run` / `service-run` workers run on a single thread
fn needs_multi_thread(cli: &Cli) -> bool {
    matches!(
        cli.command,
        Command::Daemon {
            command: DaemonCommand::Serve { .. },
        }
    )
}

fn build_runtime(cli: &Cli) -> std::io::Result<tokio::runtime::Runtime> {
    let mut builder = if needs_multi_thread(cli) {
        tokio::runtime::Builder::new_multi_thread()
    } else {
        tokio::runtime::Builder::new_current_thread()
    };
    builder.enable_all().build()
}

fn install_hooks() -> Result<(), color_eyre::Report> {
    let mut builder = color_eyre::config::HookBuilder::new();
    if std::env::var_os("NO_COLOR").is_some()
        || !std::io::IsTerminal::is_terminal(&std::io::stderr())
    {
        builder = builder.theme(color_eyre::config::Theme::new());
    }
    builder.install()?;
    Ok(())
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("homebased=info"));
    // a second init in the same process is harmless: the first subscriber wins
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use homebased::cli::Cli;

    use super::needs_multi_thread;

    #[test]
    fn only_daemon_serve_uses_multi_thread_runtime() -> Result<(), clap::Error> {
        let serve = Cli::try_parse_from(["homebased", "daemon", "serve"])?;
        assert!(needs_multi_thread(&serve));

        let status = Cli::try_parse_from(["homebased", "daemon", "status"])?;
        assert!(!needs_multi_thread(&status));

        let overview = Cli::try_parse_from(["homebased", "status"])?;
        assert!(!needs_multi_thread(&overview));

        let task_run = Cli::try_parse_from([
            "homebased",
            "task-run",
            "--home",
            "/tmp/hb",
            "--id",
            "0195f700-0000-7000-8000-000000000001",
            "--lock-fd",
            "3",
        ])?;
        assert!(!needs_multi_thread(&task_run));

        let service_run = Cli::try_parse_from([
            "homebased",
            "service-run",
            "--home",
            "/tmp/hb",
            "--id",
            "0195f700-0000-7000-8000-000000000002",
            "--lock-fd",
            "3",
        ])?;
        assert!(!needs_multi_thread(&service_run));
        Ok(())
    }
}
