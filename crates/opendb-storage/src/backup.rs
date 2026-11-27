//! Consistent single-file backups under the existing exclusive database lock.
use crate::{Error, LockedFile, PAGE_SIZE, Page, Result, Storage};
use opendb_common::CancellationToken;
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT_TEMPORARY: AtomicU64 = AtomicU64::new(0);

struct Destination {
    parent: PathBuf,
    target: PathBuf,
}
impl Destination {
    fn resolve(path: &Path) -> Result<Self> {
        let name = path
            .file_name()
            .ok_or_else(|| Error::Invalid("backup target requires a file name".into()))?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = fs::canonicalize(parent)?;
        if !parent.is_dir() {
            return Err(Error::Invalid("backup parent is not a directory".into()));
        }
        let destination = Self {
            target: parent.join(name),
            parent,
        };
        destination.ensure_absent()?;
        Ok(destination)
    }
    fn ensure_absent(&self) -> Result<()> {
        let mut wal = self.target.as_os_str().to_owned();
        wal.push("-wal");
        for path in [&self.target, &PathBuf::from(wal)] {
            match fs::symlink_metadata(path) {
                Ok(_) => {
                    return Err(Error::Invalid(
                        "backup target or its WAL already exists".into(),
                    ));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
    fn sync_parent(&self) -> Result<()> {
        #[cfg(unix)]
        File::open(&self.parent)?.sync_all()?;
        Ok(())
    }
}

// The lock is retained until publication and directory synchronization finish,
// so a concurrent opener cannot read a file that still has the temporary link.
struct Temporary {
    file: LockedFile,
    file_path: PathBuf,
    directory: Option<PathBuf>,
}
impl Temporary {
    fn create(parent: &Path) -> Result<Self> {
        for _ in 0..1024 {
            let id = NEXT_TEMPORARY.fetch_add(1, Ordering::Relaxed);
            let directory = parent.join(format!("opendb-backup-{}-{id}", std::process::id()));
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&directory) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
            let file_path = directory.join("copy.odb");
            let mut open = OpenOptions::new();
            open.read(true).write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                open.mode(0o600);
            }
            let file = match open
                .open(&file_path)
                .map_err(Error::from)
                .and_then(LockedFile::acquire)
            {
                Ok(file) => file,
                Err(error) => {
                    let _ = fs::remove_dir_all(&directory);
                    return Err(error);
                }
            };
            return Ok(Self {
                file,
                file_path,
                directory: Some(directory),
            });
        }
        Err(Error::Invalid(
            "cannot create a unique backup temporary directory".into(),
        ))
    }
    fn publish(mut self, destination: &Destination) -> Result<()> {
        // hard_link creates a new name atomically and never replaces an existing
        // file. rename would silently overwrite on Unix and is unsuitable here.
        destination.ensure_absent()?;
        fs::hard_link(&self.file_path, &destination.target)?;
        fs::remove_file(&self.file_path)?;
        if let Some(directory) = &self.directory {
            fs::remove_dir(directory)?;
        }
        self.directory = None;
        destination.sync_parent()?;
        Ok(())
    }
}
impl Drop for Temporary {
    fn drop(&mut self) {
        if let Some(path) = &self.directory {
            let _ = fs::remove_dir_all(path);
        }
    }
}

impl Storage {
    /// Checkpoints and creates a durable single-file snapshot of committed pages.
    /// The destination must not exist, including a symlink or an existing WAL.
    pub fn backup(&mut self, path: impl AsRef<Path>) -> Result<()> {
        self.backup_with_cancellation(path, &CancellationToken::new())
    }

    /// Cancellation is checked between pages and immediately before publication.
    /// Once publication starts it is completed without observing late cancellation.
    /// A publication/directory-sync I/O error can leave a complete destination file;
    /// no published path ever contains an unsynchronized partial byte copy.
    pub fn backup_with_cancellation(
        &mut self,
        path: impl AsRef<Path>,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        self.healthy()?;
        cancellation.check()?;
        let destination = Destination::resolve(path.as_ref())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if self.file.metadata()?.nlink() != 1 {
                return Err(Error::Unsupported(
                    "backup requires a uniquely linked source file".into(),
                ));
            }
        }
        let position = self.file.stream_position()?;
        let result = (|| {
            self.checkpoint()?;
            cancellation.check()?;
            let mut temporary = Temporary::create(&destination.parent)?;
            let header = self.header.encode();
            temporary.file.write_all(&header)?;
            temporary.file.write_all(&header)?;
            // Use the exclusively borrowed original descriptor. Cloning File
            // would share its seek position; source bytes are never copied concurrently.
            self.file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64))?;
            for id in 2..self.header.page_count {
                copy_point(id, cancellation)?;
                let mut bytes = [0; PAGE_SIZE];
                self.file.read_exact(&mut bytes).map_err(|error| {
                    if error.kind() == std::io::ErrorKind::UnexpectedEof {
                        Error::Corrupt("source truncated during backup".into())
                    } else {
                        error.into()
                    }
                })?;
                Page::decode(bytes, id)?;
                temporary.file.write_all(&bytes)?;
            }
            temporary.file.sync_all()?;
            cancellation.check()?;
            temporary.publish(&destination)
        })();
        let restore = self
            .file
            .seek(SeekFrom::Start(position))
            .map(|_| ())
            .map_err(Error::from);
        match (result, restore) {
            (Err(error), _) => Err(error),
            (Ok(()), restore) => restore,
        }
    }
}

#[cfg(test)]
std::thread_local! {
    static CANCEL_PAGE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    static FAIL_PAGE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}
fn copy_point(page: u64, cancellation: &CancellationToken) -> Result<()> {
    #[cfg(test)]
    {
        if CANCEL_PAGE.with(|point| point.get() == Some(page)) {
            cancellation.cancel();
        }
        if FAIL_PAGE.with(|point| point.get() == Some(page)) {
            return Err(std::io::Error::other("injected backup copy failure").into());
        }
    }
    #[cfg(not(test))]
    let _ = page;
    cancellation.check()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PageStore;

    #[test]
    fn interrupted_copy_never_publishes_partial_target_and_source_remains_usable() {
        for cancel in [false, true] {
            let number = NEXT_TEMPORARY.fetch_add(1, Ordering::Relaxed);
            let parent = std::env::temp_dir().join(format!(
                "opendb-backup-fault-{}-{number}",
                std::process::id()
            ));
            fs::create_dir(&parent).unwrap();
            let mut source = Storage::create(parent.join("source.odb"), 0).unwrap();
            for _ in 0..5 {
                source.allocate_page().unwrap();
            }
            let expected = source.info();
            let original_position = source.file.stream_position().unwrap();
            if cancel {
                CANCEL_PAGE.with(|point| point.set(Some(3)));
            } else {
                FAIL_PAGE.with(|point| point.set(Some(3)));
            }
            let result = source
                .backup_with_cancellation(parent.join("target.odb"), &CancellationToken::new());
            CANCEL_PAGE.with(|point| point.set(None));
            FAIL_PAGE.with(|point| point.set(None));
            assert!(if cancel {
                matches!(result, Err(Error::Cancelled))
            } else {
                matches!(result, Err(Error::Io(_)))
            });
            assert!(!parent.join("target.odb").exists());
            assert_eq!(fs::read_dir(&parent).unwrap().count(), 1);
            assert_eq!(source.file.stream_position().unwrap(), original_position);
            assert_eq!(source.info().page_count, expected.page_count);
            source.read_page(2).unwrap();
            source.allocate_page().unwrap();
            drop(source);
            fs::remove_dir_all(parent).unwrap();
        }
    }

    #[test]
    fn copy_validates_physical_pages_even_when_the_cache_is_valid() {
        for truncate in [false, true] {
            let number = NEXT_TEMPORARY.fetch_add(1, Ordering::Relaxed);
            let parent = std::env::temp_dir().join(format!(
                "opendb-backup-corrupt-{}-{number}",
                std::process::id()
            ));
            fs::create_dir(&parent).unwrap();
            let mut source = Storage::create(parent.join("source.odb"), 8).unwrap();
            source.allocate_page().unwrap();
            source.allocate_page().unwrap();
            // The cached page is still healthy. Damage only the physical file.
            if truncate {
                source.file.set_len(3 * PAGE_SIZE as u64 + 100).unwrap();
            } else {
                source
                    .file
                    .seek(SeekFrom::Start(2 * PAGE_SIZE as u64 + 50))
                    .unwrap();
                source.file.write_all(&[0xff]).unwrap();
            }
            source.read_page(2).unwrap();
            let position = source.file.stream_position().unwrap();
            assert!(matches!(
                source.backup(parent.join("target.odb")),
                Err(Error::Corrupt(_))
            ));
            assert_eq!(source.file.stream_position().unwrap(), position);
            assert!(!parent.join("target.odb").exists());
            assert_eq!(fs::read_dir(&parent).unwrap().count(), 1);
            drop(source);
            fs::remove_dir_all(parent).unwrap();
        }
    }
}
