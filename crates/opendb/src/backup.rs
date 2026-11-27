use crate::{CancellationToken, Database, Error, Result};
use std::path::Path;

impl Database {
    /// Validates the current committed database and publishes a durable standalone
    /// copy without replacing any existing file. Active transactions are rejected.
    pub fn backup(&mut self, path: impl AsRef<Path>) -> Result<()> {
        self.backup_with_cancellation(path, &CancellationToken::new())
    }

    /// Validation and page copying poll cancellation between reads and rows.
    /// Individual I/O and synchronization calls are not preemptible. Cancellation
    /// never rolls back existing writes.
    pub fn backup_with_cancellation(
        &mut self,
        path: impl AsRef<Path>,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        if self.in_transaction() {
            return Err(Error::Invalid(
                "cannot back up an active transaction; commit or roll back first".into(),
            ));
        }
        cancellation.check()?;
        self.check_with_cancellation(cancellation)?;
        cancellation.check()?;
        self.storage.backup_with_cancellation(path, cancellation)
    }
}
