use clap::{Args, Subcommand};
use conveyor_core::Role;
use uuid::Uuid;

#[derive(Debug, Args)]
pub struct KeysArgs {
    #[command(subcommand)]
    pub command: KeysCommand,
}

#[derive(Debug, Subcommand)]
pub enum KeysCommand {
    /// Create a key and print its secret, which cannot be shown again.
    Create {
        /// What the key is for, e.g. the service that uses it.
        #[arg(long)]
        name: String,

        /// producer, worker or admin.
        #[arg(long)]
        role: Role,

        /// Queues the key may use. Every queue if absent.
        #[arg(long, value_delimiter = ',')]
        queues: Vec<String>,

        /// Requests per second. The server's default if absent.
        #[arg(long)]
        rate_per_sec: Option<i32>,
    },
    /// List keys, revoked ones included.
    List,
    /// Revoke a key for good.
    Revoke { id: Uuid },
}
