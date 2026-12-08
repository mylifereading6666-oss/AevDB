use aevdb::Database;
use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Help,
    Stats(PathBuf),
    Checkpoint(PathBuf),
    Backup {
        source: PathBuf,
        destination: PathBuf,
    },
}

fn usage() {
    println!(
        "AevDB embedded database tools\n\n\
         Usage:\n\
         aevdb stats <database.wal>\n\
         aevdb checkpoint <database.wal>\n\
         aevdb backup <database.wal> <backup.wal>\n\
         aevdb help\n"
    );
}

fn parse_args(args: impl IntoIterator<Item = String>) -> Result<Command, String> {
    let mut args = args.into_iter();
    let Some(action) = args.next() else {
        return Ok(Command::Help);
    };

    let command = match action.as_str() {
        "help" | "--help" | "-h" => Command::Help,
        "stats" => Command::Stats(next_path(&mut args, "database path")?),
        "checkpoint" => Command::Checkpoint(next_path(&mut args, "database path")?),
        "backup" => Command::Backup {
            source: next_path(&mut args, "source database path")?,
            destination: next_path(&mut args, "backup destination path")?,
        },
        _ => return Err(format!("unknown command: {action}")),
    };

    if args.next().is_some() {
        return Err("too many arguments".to_owned());
    }
    Ok(command)
}

fn next_path(
    args: &mut impl Iterator<Item = String>,
    description: &str,
) -> Result<PathBuf, String> {
    args.next()
        .map(PathBuf::from)
        .ok_or_else(|| format!("missing {description}"))
}

fn run(command: Command) -> Result<(), String> {
    match command {
        Command::Help => usage(),
        Command::Stats(path) => {
            let db = Database::open(path).map_err(|error| error.to_string())?;
            let stats = db.stats().map_err(|error| error.to_string())?;
            println!("Nodes: {}", stats.node_count);
            println!("Edges: {}", stats.edge_count);
            println!("Property indexes: {}", stats.property_index_count);
            println!("WAL size: {} bytes", stats.wal_bytes);
            println!("Next WAL sequence: {}", stats.next_wal_sequence);
            println!("Healthy: {}", stats.healthy);
            println!("Recovered WAL records: {}", stats.recovered_wal_records);
            println!("Committed WAL records: {}", stats.committed_wal_records);
            println!("Checkpoints: {}", stats.checkpoint_count);
            println!("Backups: {}", stats.backup_count);
        }
        Command::Checkpoint(path) => {
            let mut db = Database::open(path).map_err(|error| error.to_string())?;
            db.checkpoint().map_err(|error| error.to_string())?;
            println!("Checkpoint completed.");
        }
        Command::Backup {
            source,
            destination,
        } => {
            let mut db = Database::open(source).map_err(|error| error.to_string())?;
            db.backup_to(destination)
                .map_err(|error| error.to_string())?;
            println!("Backup created.");
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    let command = match parse_args(env::args().skip(1)) {
        Ok(command) => command,
        Err(error) => {
            eprintln!("Error: {error}");
            usage();
            return ExitCode::FAILURE;
        }
    };

    match run(command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("AevDB error: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_stats_command() {
        assert_eq!(
            parse_args(["stats", "store.wal"].map(str::to_owned)).unwrap(),
            Command::Stats(PathBuf::from("store.wal"))
        );
    }

    #[test]
    fn parses_backup_command() {
        assert_eq!(
            parse_args(["backup", "store.wal", "copy.wal"].map(str::to_owned)).unwrap(),
            Command::Backup {
                source: PathBuf::from("store.wal"),
                destination: PathBuf::from("copy.wal"),
            }
        );
    }

    #[test]
    fn rejects_missing_and_extra_arguments() {
        assert!(parse_args(["stats"].map(str::to_owned)).is_err());
        assert!(parse_args(["backup", "store.wal"].map(str::to_owned)).is_err());
        assert!(parse_args(["stats", "store.wal", "extra"].map(str::to_owned)).is_err());
    }
}
