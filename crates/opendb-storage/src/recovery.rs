use crate::{PAGE_SIZE, Page, format::Header};
use opendb_common::{Error, Result};
use opendb_wal::{Batch, MAX_WAL_BYTES};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

pub(crate) fn wal_path(path: &Path) -> Result<PathBuf> {
    let path = fs::canonicalize(path)?;
    let mut name = path.as_os_str().to_owned();
    name.push("-wal");
    Ok(PathBuf::from(name))
}

fn sync_parent(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path.parent().unwrap_or(Path::new(".")))?.sync_all()?;
    Ok(())
}

pub(crate) fn sync_file(file: &File, mode: crate::SyncMode) -> std::io::Result<()> {
    match mode {
        crate::SyncMode::Full => file.sync_all(),
        crate::SyncMode::Fsync => {
            #[cfg(target_os = "macos")]
            {
                use std::os::fd::AsRawFd;
                #[allow(unsafe_code)]
                unsafe extern "C" {
                    fn fsync(fd: i32) -> i32;
                }
                // SAFETY: `file` owns an open, valid file descriptor for the call duration.
                #[allow(unsafe_code)]
                let rc = unsafe { fsync(file.as_raw_fd()) };
                if rc != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            }
            #[cfg(not(target_os = "macos"))]
            {
                file.sync_data()
            }
        }
        crate::SyncMode::Normal | crate::SyncMode::Off => Ok(()),
    }
}

pub(crate) fn remove_empty_wal(path: &Path) -> Result<()> {
    match fs::metadata(path) {
        Ok(meta) if meta.len() == 0 => {
            fs::remove_file(path)?;
            sync_parent(path)
        }
        Ok(_) => Err(Error::Invalid("nonempty WAL requires recovery".into())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

pub(crate) struct WalState {
    file: Arc<File>,
    pub(crate) bytes: usize,
    pages: Arc<HashMap<u64, u64>>,
}
impl WalState {
    pub(crate) fn contains_page(&self, id: u64) -> bool {
        self.pages.contains_key(&id)
    }
    pub(crate) fn shared_overlay(&self) -> (Arc<File>, Arc<HashMap<u64, u64>>) {
        (Arc::clone(&self.file), Arc::clone(&self.pages))
    }
    pub(crate) fn snapshot_pages(
        &mut self,
        cipher: Option<&crate::crypto::PageCipher>,
    ) -> Result<BTreeMap<u64, std::sync::Arc<Page>>> {
        let ids = self.pages.keys().copied().collect::<Vec<_>>();
        let mut pages = BTreeMap::new();
        for id in ids {
            pages.insert(
                id,
                std::sync::Arc::new(
                    self.read_page(id, cipher)?
                        .ok_or_else(|| Error::Corrupt("missing live WAL snapshot page".into()))?,
                ),
            );
        }
        Ok(pages)
    }
    pub(crate) fn read_page(
        &self,
        id: u64,
        cipher: Option<&crate::crypto::PageCipher>,
    ) -> Result<Option<Page>> {
        let Some(offset) = self.pages.get(&id) else {
            return Ok(None);
        };
        let mut bytes = [0; PAGE_SIZE];
        #[cfg(any(unix, windows))]
        {
            crate::read_exact_at_file(&self.file, &mut bytes, *offset)?;
        }
        #[cfg(not(any(unix, windows)))]
        {
            let mut file = &self.file;
            file.seek(SeekFrom::Start(*offset))?;
            file.read_exact(&mut bytes)?;
        }
        Ok(Some(crate::format::decode_page(cipher, bytes, id)?))
    }
}

fn prepare_wal_append<'a>(
    path: &Path,
    state: &'a mut Option<WalState>,
    base: &Header,
    frame_bytes: usize,
    directory_synced: &mut bool,
) -> Result<(&'a mut WalState, Vec<u8>, usize)> {
    if state.is_none() {
        let (wal, created) = match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
        {
            Ok(wal) => (wal, true),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let wal = OpenOptions::new().read(true).write(true).open(path)?;
                if wal.metadata()?.len() != 0 {
                    return Err(Error::Corrupt(
                        "nonempty WAL before commit; reopen required".into(),
                    ));
                }
                (wal, false)
            }
            Err(e) => return Err(e.into()),
        };
        if created || !*directory_synced {
            sync_parent(path)?;
            *directory_synced = true;
        }
        *state = Some(WalState {
            file: Arc::new(wal),
            bytes: 0,
            pages: Arc::new(HashMap::new()),
        });
    }
    let state = state.as_mut().expect("WAL initialized");
    let header = if state.bytes == 0 {
        opendb_wal::encode_stream_header(&base.encode())
    } else {
        Vec::new()
    };
    let target_len = state
        .bytes
        .checked_add(header.len())
        .and_then(|n| n.checked_add(frame_bytes))
        .filter(|n| *n <= MAX_WAL_BYTES)
        .ok_or_else(|| Error::Invalid("WAL stream exceeds 512 MiB".into()))?;
    if state.file.metadata()?.len() != state.bytes as u64 {
        return Err(Error::Corrupt(
            "WAL size changed while database is open".into(),
        ));
    }
    (&*state.file).seek(SeekFrom::Start(state.bytes as u64))?;
    point("before_wal_write")?;
    Ok((state, header, target_len))
}

fn finish_wal_append(
    state: &mut WalState,
    page_ids: impl IntoIterator<Item = u64>,
    header_len: usize,
    target_len: usize,
    sync_mode: crate::SyncMode,
) -> Result<()> {
    point("before_wal_sync")?;
    sync_file(&state.file, sync_mode)?;
    point("after_wal_sync")?;
    let images =
        state.bytes + header_len + opendb_wal::ENVELOPE_SIZE + opendb_wal::PAGE_IMAGES_OFFSET;
    let pages = Arc::make_mut(&mut state.pages);
    for (index, id) in page_ids.into_iter().enumerate() {
        pages.insert(id, (images + index * (8 + PAGE_SIZE) + 8) as u64);
    }
    state.bytes = target_len;
    Ok(())
}

/// Publish only after the complete frame has been synchronized. The index is
/// transient and reconstructible; it never replaces the durable WAL contents.
pub(crate) fn append(
    path: &Path,
    state: &mut Option<WalState>,
    base: &Header,
    page_ids: impl IntoIterator<Item = u64>,
    bytes: &[u8],
    directory_synced: &mut bool,
    sync_mode: crate::SyncMode,
) -> Result<()> {
    let (state, header, target_len) =
        prepare_wal_append(path, state, base, bytes.len(), directory_synced)?;
    #[cfg(test)]
    {
        (&*state.file).write_all(&header)?;
        (&*state.file).write_all(&bytes[..bytes.len() / 2])?;
        point("mid_wal_write")?;
        (&*state.file).write_all(&bytes[bytes.len() / 2..])?;
    }
    #[cfg(not(test))]
    {
        if !header.is_empty() {
            (&*state.file).write_all(&header)?;
        }
        (&*state.file).write_all(bytes)?;
    }
    finish_wal_append(state, page_ids, header.len(), target_len, sync_mode)
}

/// Streams a large wrapped WAL frame directly to the WAL file without buffering
/// the entire multi-megabyte frame in heap memory.
#[allow(clippy::too_many_arguments)]
pub(crate) fn append_streamed(
    path: &Path,
    state: &mut Option<WalState>,
    base: &Header,
    meta: &opendb_wal::FrameMeta,
    pages: &[&Page],
    cipher: Option<&crate::crypto::PageCipher>,
    directory_synced: &mut bool,
    sync_mode: crate::SyncMode,
) -> Result<()> {
    let frame_bytes = opendb_wal::wrapped_frame_size(pages.len())?;
    let (state, header, target_len) =
        prepare_wal_append(path, state, base, frame_bytes, directory_synced)?;
    let header_len = header.len();
    {
        let mut writer = BufWriter::with_capacity(256 * 1024, &*state.file);
        if !header.is_empty() {
            writer.write_all(&header)?;
        }
        opendb_wal::encode_wrapped_pages_to_writer(&mut writer, meta, pages.len(), |idx, dst| {
            let page = pages[idx];
            crate::format::encode_page_into(cipher, page, dst)?;
            Ok(page.id)
        })?;
        writer.flush()?;
    }
    finish_wal_append(
        state,
        pages.iter().map(|p| p.id),
        header_len,
        target_len,
        sync_mode,
    )
}

pub(crate) fn checkpoint(
    file: &mut File,
    state: &mut WalState,
    expected: &Header,
    cipher: Option<&crate::crypto::PageCipher>,
    sync_mode: crate::SyncMode,
) -> Result<()> {
    let apply_sync = if sync_mode == crate::SyncMode::Normal {
        state.file.sync_all()?;
        crate::SyncMode::Full
    } else {
        sync_mode
    };
    merge_and_apply_stream(
        file,
        &state.file,
        Some((state.bytes, expected)),
        cipher,
        apply_sync,
    )?;
    point("before_wal_clear")?;
    state.file.set_len(0)?;
    sync_file(&state.file, apply_sync)?;
    point("after_wal_clear")?;
    Ok(())
}

fn read_wal(wal: &mut File) -> Result<Vec<u8>> {
    if wal.metadata()?.len() > MAX_WAL_BYTES as u64 {
        return Err(Error::Corrupt("WAL exceeds size limit".into()));
    }
    let mut bytes = Vec::new();
    Read::by_ref(wal)
        .take(MAX_WAL_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_WAL_BYTES {
        return Err(Error::Corrupt("WAL exceeds size limit".into()));
    }
    Ok(bytes)
}

#[allow(dead_code)]
pub(crate) fn recover(file: &mut File, path: &Path) -> Result<()> {
    recover_with_cipher(file, path, None)
}

pub(crate) fn recover_with_cipher(
    file: &mut File,
    path: &Path,
    cipher: Option<&crate::crypto::PageCipher>,
) -> Result<()> {
    let mut wal = match OpenOptions::new().read(true).write(true).open(path) {
        Ok(wal) => wal,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let len = wal.metadata()?.len();
    if len > MAX_WAL_BYTES as u64 {
        return Err(Error::Corrupt("WAL exceeds size limit".into()));
    }
    if len == 0 {
        return Ok(());
    }
    let mut magic = [0u8; 8];
    let is_stream = if len >= 8 {
        wal.seek(SeekFrom::Start(0))?;
        wal.read_exact(&mut magic)?;
        wal.seek(SeekFrom::Start(0))?;
        &magic == opendb_wal::STREAM_MAGIC
    } else {
        wal.seek(SeekFrom::Start(0))?;
        false
    };
    if is_stream {
        merge_and_apply_stream(file, &wal, None, cipher, crate::SyncMode::Full)?;
    } else {
        let bytes = read_wal(&mut wal)?;
        if let Some(batch) = opendb_wal::decode(&bytes)? {
            validate_with_cipher(file, &batch, cipher)?;
            apply(file, &batch, crate::SyncMode::Full)?;
        }
    }
    // An incomplete tail never reaches main-file writes. A full frame is redoable.
    wal.set_len(0)?;
    wal.sync_all()?;
    Ok(())
}

/// Validate the entire stream incrementally using fixed buffers and apply only
/// each page's newest committed image directly from WAL offsets.
fn merge_and_apply_stream(
    file: &mut File,
    mut wal: &File,
    expected_live: Option<(usize, &Header)>,
    cipher: Option<&crate::crypto::PageCipher>,
    sync_mode: crate::SyncMode,
) -> Result<()> {
    let wal_len_u64 = wal.metadata()?.len();
    if wal_len_u64 > MAX_WAL_BYTES as u64 {
        return Err(Error::Corrupt("oversized WAL stream".into()));
    }
    let file_len = wal_len_u64 as usize;
    if let Some((expected_bytes, _)) = expected_live
        && file_len != expected_bytes
    {
        return Err(Error::Corrupt("WAL size changed before checkpoint".into()));
    }
    wal.seek(SeekFrom::Start(0))?;

    let mut latest_pages: BTreeMap<u64, u64> = BTreeMap::new();
    let mut targets: BTreeMap<u64, Header> = BTreeMap::new();
    let mut base_hdr: Option<Header> = None;
    let mut current_hdr: Option<Header> = None;
    let mut seen: HashSet<u64> = HashSet::new();

    let scanned = {
        let mut reader = BufReader::with_capacity(256 * 1024, wal);
        opendb_wal::scan_stream(
            &mut reader,
            file_len,
            |_, id, image| crate::format::validate_page_image(cipher, *image, id),
            |raw_base, meta, frame_offsets| {
                if base_hdr.is_none() {
                    let base = Header::decode(raw_base)?;
                    if (base.features & crate::format::FEATURE_ENCRYPTED != 0) != cipher.is_some()
                        || cipher.is_some_and(|c| !c.verify_key_check(&base.key_check))
                    {
                        return Err(Error::Corrupt("WAL encryption metadata mismatch".into()));
                    }
                    targets.insert(base.generation, base.clone());
                    current_hdr = Some(base.clone());
                    base_hdr = Some(base);
                }
                let base = base_hdr.as_ref().expect("base header initialized");
                let current = current_hdr.as_ref().expect("current header initialized");
                let target = Header::decode(&meta.header)?;
                if (target.features & crate::format::FEATURE_ENCRYPTED != 0) != cipher.is_some()
                    || cipher.is_some_and(|c| !c.verify_key_check(&target.key_check))
                {
                    return Err(Error::Corrupt(
                        "WAL target encryption metadata mismatch".into(),
                    ));
                }
                if meta.uuid != base.uuid
                    || target.uuid != base.uuid
                    || meta.base_generation != current.generation
                    || current.generation.checked_add(1) != Some(meta.target_generation)
                    || target.generation != meta.target_generation
                    || target.page_count != meta.page_count
                    || target.catalog_root != meta.catalog_root
                    || target.page_count < current.page_count
                    || target.features & current.features != current.features
                {
                    return Err(Error::Corrupt(
                        "WAL transaction chain or metadata mismatch".into(),
                    ));
                }
                seen.clear();
                seen.reserve(frame_offsets.len());
                for &(id, wal_offset) in frame_offsets {
                    if id < 2 || id >= target.page_count || !seen.insert(id) {
                        return Err(Error::Corrupt("WAL duplicate or out-of-range page".into()));
                    }
                    latest_pages.insert(id, wal_offset);
                }
                if target.page_count - current.page_count > frame_offsets.len() as u64 {
                    return Err(Error::Corrupt("WAL omits allocated pages".into()));
                }
                for id in current.page_count..target.page_count {
                    if !seen.contains(&id) {
                        return Err(Error::Corrupt("WAL missing allocated page image".into()));
                    }
                }
                targets.insert(target.generation, target.clone());
                current_hdr = Some(target);
                Ok(())
            },
        )?
    };

    let Some(scanned) = scanned else {
        if expected_live.is_some() {
            return Err(Error::Corrupt("incomplete live WAL header".into()));
        }
        return Ok(());
    };

    let base = match base_hdr {
        Some(base) => base,
        None => {
            let base = Header::decode(&scanned.base_header)?;
            targets.insert(base.generation, base.clone());
            current_hdr = Some(base.clone());
            base
        }
    };
    let current = current_hdr.expect("current header initialized");

    if let Some((expected_bytes, expected)) = expected_live {
        if scanned.committed_bytes != expected_bytes {
            return Err(Error::Corrupt("incomplete live WAL transaction".into()));
        }
        if scanned.frame_count == 0 {
            return Err(Error::Corrupt(
                "live WAL has no committed transaction".into(),
            ));
        }
        if &current != expected {
            return Err(Error::Corrupt(
                "live WAL differs from published logical metadata".into(),
            ));
        }
    }

    let mut anchor: Option<(u64, u64)> = None;
    for slot in 0..2 {
        let mut bytes = [0; PAGE_SIZE];
        file.seek(SeekFrom::Start(slot * PAGE_SIZE as u64))?;
        match file.read_exact(&mut bytes) {
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => continue,
            Err(e) => return Err(e.into()),
            Ok(()) => {}
        }
        match Header::decode(&bytes) {
            Ok(header) => {
                if header.uuid != base.uuid || header.generation > current.generation {
                    return Err(Error::Corrupt("foreign or stale WAL stream".into()));
                }
                if let Some(expected) = targets.get(&header.generation) {
                    if &header != expected {
                        return Err(Error::Corrupt(
                            "WAL conflicts with physical metadata".into(),
                        ));
                    }
                    if anchor.is_none_or(|(_, generation)| header.generation > generation) {
                        anchor = Some((slot, header.generation));
                    }
                } else if header.generation >= base.generation {
                    return Err(Error::Corrupt("physical metadata not in WAL chain".into()));
                }
            }
            Err(e @ Error::Unsupported(_)) => return Err(e),
            Err(_) => {}
        }
    }
    let (anchor_slot, _) =
        anchor.ok_or_else(|| Error::Corrupt("no physical metadata matches WAL stream".into()))?;
    if scanned.frame_count == 0 {
        return Ok(());
    }
    apply_stream_offsets(
        file,
        wal,
        &latest_pages,
        1 - anchor_slot,
        &current.encode(),
        sync_mode,
    )
}

#[cfg(not(any(unix, windows)))]
fn read_wal_page_at(mut wal: &File, offset: u64, out: &mut [u8; PAGE_SIZE]) -> Result<()> {
    wal.seek(SeekFrom::Start(offset))?;
    wal.read_exact(out)?;
    Ok(())
}

#[cfg(any(unix, windows))]
fn read_wal_page_at(wal: &File, offset: u64, out: &mut [u8; PAGE_SIZE]) -> Result<()> {
    crate::read_exact_at_file(wal, out, offset)?;
    Ok(())
}

#[cfg(test)]
fn apply_stream_offsets(
    file: &mut File,
    wal: &File,
    pages: &BTreeMap<u64, u64>,
    header_slot: u64,
    header: &[u8; PAGE_SIZE],
    sync_mode: crate::SyncMode,
) -> Result<()> {
    let mut buf = [0u8; PAGE_SIZE];
    for (&id, &wal_offset) in pages {
        read_wal_page_at(wal, wal_offset, &mut buf)?;
        file.seek(SeekFrom::Start(id * PAGE_SIZE as u64))?;
        file.write_all(&buf[..128])?;
        point("mid_page_write")?;
        file.write_all(&buf[128..])?;
        point("after_page_write")?;
    }
    write_committed_headers(file, header_slot, header, sync_mode)
}

#[cfg(not(test))]
fn apply_stream_offsets(
    file: &mut File,
    wal: &File,
    pages: &BTreeMap<u64, u64>,
    header_slot: u64,
    header: &[u8; PAGE_SIZE],
    sync_mode: crate::SyncMode,
) -> Result<()> {
    const MAX_RUN_PAGES: usize = 256;
    let mut run_buf = Vec::with_capacity(MAX_RUN_PAGES.min(pages.len().max(1)) * PAGE_SIZE);
    let mut run_start: Option<u64> = None;
    let mut expected_next: u64 = 0;

    let flush_run = |file: &mut File, start_id: Option<u64>, buf: &mut Vec<u8>| -> Result<()> {
        if let Some(id) = start_id
            && !buf.is_empty()
        {
            file.seek(SeekFrom::Start(id * PAGE_SIZE as u64))?;
            file.write_all(buf)?;
            buf.clear();
        }
        Ok(())
    };

    for (&id, &wal_offset) in pages {
        if run_start.is_some()
            && (id != expected_next || run_buf.len() >= MAX_RUN_PAGES * PAGE_SIZE)
        {
            flush_run(file, run_start, &mut run_buf)?;
            run_start = None;
        }
        if run_start.is_none() {
            run_start = Some(id);
        }
        let off = run_buf.len();
        run_buf.resize(off + PAGE_SIZE, 0);
        let dst: &mut [u8; PAGE_SIZE] = (&mut run_buf[off..off + PAGE_SIZE])
            .try_into()
            .expect("page slice");
        read_wal_page_at(wal, wal_offset, dst)?;
        expected_next = id + 1;
    }
    flush_run(file, run_start, &mut run_buf)?;
    write_committed_headers(file, header_slot, header, sync_mode)
}

fn validate_with_cipher(
    file: &mut File,
    batch: &Batch,
    cipher: Option<&crate::crypto::PageCipher>,
) -> Result<()> {
    let target = Header::decode(&batch.header)?;
    if (target.features & crate::format::FEATURE_ENCRYPTED != 0) != cipher.is_some()
        || cipher.is_some_and(|c| !c.verify_key_check(&target.key_check))
    {
        return Err(Error::Corrupt(
            "WAL target encryption metadata mismatch".into(),
        ));
    }
    if target.uuid != batch.uuid
        || target.generation != batch.target_generation
        || target.page_count != batch.page_count
        || target.catalog_root != batch.catalog_root
    {
        return Err(Error::Corrupt("WAL target metadata mismatch".into()));
    }
    let mut base_count = None;
    let mut found = false;
    for slot in 0..2 {
        let mut bytes = [0; PAGE_SIZE];
        file.seek(SeekFrom::Start(slot * PAGE_SIZE as u64))?;
        match file.read_exact(&mut bytes) {
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => continue,
            Err(e) => return Err(e.into()),
            Ok(()) => {}
        }
        match Header::decode(&bytes) {
            Ok(header) => {
                if header.uuid != batch.uuid || header.generation > batch.target_generation {
                    return Err(Error::Corrupt(
                        "WAL belongs to a different database or older generation".into(),
                    ));
                }
                if header.generation == batch.base_generation {
                    if header.page_count > batch.page_count {
                        return Err(Error::Corrupt("WAL shrinks database".into()));
                    }
                    base_count = Some(header.page_count);
                    found = true;
                } else if header.generation == batch.target_generation {
                    if header != target {
                        return Err(Error::Corrupt(
                            "WAL conflicts with published metadata".into(),
                        ));
                    }
                    found = true;
                }
            }
            Err(e @ Error::Unsupported(_)) => return Err(e),
            Err(_) => {}
        }
    }
    if !found {
        return Err(Error::Corrupt(
            "no database metadata matches WAL base or target".into(),
        ));
    }
    let mut seen = HashSet::new();
    for (id, image) in &batch.pages {
        if *id < 2 || *id >= batch.page_count || !seen.insert(*id) {
            return Err(Error::Corrupt("WAL duplicate or out-of-range page".into()));
        }
        crate::format::validate_page_image(cipher, *image, *id)?;
    }
    if let Some(count) = base_count {
        // Bounded by the frame size before iterating, preventing hostile huge ranges.
        if batch.page_count - count > batch.pages.len() as u64 {
            return Err(Error::Corrupt("WAL omits new pages".into()));
        }
        for id in count..batch.page_count {
            if !seen.contains(&id) {
                return Err(Error::Corrupt("WAL missing allocated page image".into()));
            }
        }
    }
    Ok(())
}

fn apply(file: &mut File, batch: &Batch, sync_mode: crate::SyncMode) -> Result<()> {
    for (id, bytes) in &batch.pages {
        file.seek(SeekFrom::Start(id * PAGE_SIZE as u64))?;
        file.write_all(&bytes[..128])?;
        point("mid_page_write")?;
        file.write_all(&bytes[128..])?;
        point("after_page_write")?;
    }
    write_committed_headers(file, batch.header_slot, &batch.header, sync_mode)
}

#[cfg(test)]
fn write_committed_headers(
    file: &mut File,
    header_slot: u64,
    header: &[u8; PAGE_SIZE],
    sync_mode: crate::SyncMode,
) -> Result<()> {
    point("after_data_write")?;
    file.seek(SeekFrom::Start(header_slot * PAGE_SIZE as u64))?;
    file.write_all(&header[..128])?;
    point("mid_header_write")?;
    file.write_all(&header[128..])?;
    point("after_header_write")?;
    // The already-synchronized redo frame protects both data pages and this
    // first header, including storage reordering them before this shared sync.
    // Keep the other old header intact until this complete state is durable.
    sync_file(file, sync_mode)?;
    point("after_header_sync")?;
    // Keep two copies of the latest committed root/count before clearing redo.
    // The first copy is durable before the previous metadata is overwritten.
    file.seek(SeekFrom::Start((1 - header_slot) * PAGE_SIZE as u64))?;
    file.write_all(&header[..128])?;
    point("mid_mirror_write")?;
    file.write_all(&header[128..])?;
    sync_file(file, sync_mode)?;
    point("after_mirror_sync")?;
    Ok(())
}

#[cfg(not(test))]
fn write_committed_headers(
    file: &mut File,
    header_slot: u64,
    header: &[u8; PAGE_SIZE],
    sync_mode: crate::SyncMode,
) -> Result<()> {
    point("after_data_write")?;
    file.seek(SeekFrom::Start(header_slot * PAGE_SIZE as u64))?;
    file.write_all(header)?;
    sync_file(file, sync_mode)?;
    // Keep two copies of the latest committed root/count before clearing redo.
    // The first copy is durable before the previous metadata is overwritten.
    file.seek(SeekFrom::Start((1 - header_slot) * PAGE_SIZE as u64))?;
    file.write_all(header)?;
    sync_file(file, sync_mode)?;
    Ok(())
}

#[cfg(test)]
std::thread_local! {
    static IO_FAULT: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}
fn point(stage: &str) -> Result<()> {
    crash_at(stage);
    #[cfg(test)]
    if IO_FAULT.with(|fault| fault.get() == Some(stage)) {
        return Err(std::io::Error::other(format!("injected I/O failure at {stage}")).into());
    }
    Ok(())
}

// Crash controls exist only in the storage unit-test binary, never in production.
#[cfg(test)]
fn crash_at(stage: &str) {
    if std::env::var("OPENDB_CRASH_STAGE").ok().as_deref() == Some(stage) {
        std::process::exit(86);
    }
}
#[cfg(not(test))]
fn crash_at(_: &str) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PageStore, Storage};
    use std::{
        collections::BTreeMap,
        process::Command,
        sync::atomic::{AtomicU64, Ordering},
    };
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Fixture(PathBuf);
    impl Fixture {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!(
                "opendb-recovery-{}-{}.odb",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            )))
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
            let _ = fs::remove_file(wal_path_without_resolve(&self.0));
        }
    }
    fn wal_path_without_resolve(path: &Path) -> PathBuf {
        let mut name = path.as_os_str().to_owned();
        name.push("-wal");
        PathBuf::from(name)
    }

    #[test]
    fn committed_batch_recovers_at_each_write_boundary() {
        for stage in [
            "after_wal_sync",
            "mid_page_write",
            "after_page_write",
            "after_data_write",
            "mid_header_write",
            "after_header_write",
            "after_header_sync",
            "mid_mirror_write",
            "after_mirror_sync",
            "before_wal_clear",
            "after_wal_clear",
        ] {
            let f = Fixture::new();
            let mut db = Storage::create(&f.0, 0).unwrap();
            let id = db.allocate_page().unwrap();
            db.write_page(&Page::new(id, 9, b"before".to_vec()).unwrap())
                .unwrap();
            db.sync().unwrap();
            drop(db);
            let child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "recovery::tests::child_commit_crash",
                ])
                .env("OPENDB_TEST_PATH", &f.0)
                .env("OPENDB_CRASH_STAGE", stage)
                .output()
                .unwrap();
            assert_eq!(
                child.status.code(),
                Some(86),
                "stage {stage}: {}",
                String::from_utf8_lossy(&child.stderr)
            );
            for _ in 0..2 {
                // Replay must be idempotent.
                let mut db = Storage::open(&f.0, 0).unwrap();
                assert_eq!(db.info().page_count, 4, "{stage}");
                assert_eq!(db.read_page(2).unwrap().payload, vec![7; 2000], "{stage}");
                assert_eq!(db.read_page(3).unwrap().payload, b"new page", "{stage}");
            }
        }
    }

    #[test]
    #[ignore = "crash subprocess helper"]
    fn child_commit_crash() {
        let path = std::env::var_os("OPENDB_TEST_PATH").unwrap();
        let mut db = Storage::open(path, 0).unwrap();
        let pages = BTreeMap::from([
            (2, Page::new(2, 9, vec![7; 2000]).unwrap()),
            (3, Page::new(3, 9, b"new page".to_vec()).unwrap()),
        ]);
        db.commit_pages(&pages, 4, 0).unwrap();
        db.checkpoint().unwrap();
        panic!("configured crash stage not reached");
    }

    #[test]
    fn incomplete_tail_is_discarded_without_touching_data() {
        let f = Fixture::new();
        drop(Storage::create(&f.0, 0).unwrap());
        let path = wal_path(&f.0).unwrap();
        fs::write(&path, b"ODBWAL").unwrap();
        let db = Storage::open(&f.0, 0).unwrap();
        assert_eq!(db.info().page_count, 2);
        assert_eq!(fs::metadata(path).unwrap().len(), 0);
    }

    #[test]
    fn io_failures_poison_handle_and_reopen_resolves_commit_status() {
        for stage in [
            "before_wal_write",
            "mid_wal_write",
            "before_wal_sync",
            "after_wal_sync",
            "mid_page_write",
            "after_data_write",
            "mid_header_write",
            "mid_mirror_write",
            "after_mirror_sync",
            "before_wal_clear",
        ] {
            let f = Fixture::new();
            let mut db = Storage::create(&f.0, 2).unwrap();
            let id = db.allocate_page().unwrap();
            db.write_page(&Page::new(id, 9, b"old".to_vec()).unwrap())
                .unwrap();
            db.sync().unwrap();
            let pages = BTreeMap::from([(id, Page::new(id, 9, b"new".to_vec()).unwrap())]);
            IO_FAULT.with(|fault| fault.set(Some(stage)));
            let result = db.commit_pages(&pages, 3, 0).and_then(|()| db.checkpoint());
            IO_FAULT.with(|fault| fault.set(None));
            assert!(matches!(result, Err(Error::Io(_))), "{stage}");
            assert!(db.read_page(id).is_err());
            assert!(db.sync().is_err());
            assert!(db.commit_pages(&pages, 3, 0).is_err());
            drop(db);
            let mut db = Storage::open(&f.0, 0).unwrap();
            assert_eq!(
                db.read_page(id).unwrap().payload,
                if stage == "before_wal_write" || stage == "mid_wal_write" {
                    b"old"
                } else {
                    b"new"
                }
            );
        }
    }

    #[test]
    fn complete_corrupt_log_is_retained_and_database_is_not_modified() {
        let f = Fixture::new();
        let db = Storage::create(&f.0, 0).unwrap();
        let original = fs::read(&f.0).unwrap();
        let header = Header {
            uuid: db.info().uuid,
            features: 0,
            catalog_root: 0,
            generation: 1,
            page_count: 2,
            key_check: [0; 16],
        };
        let batch = Batch {
            uuid: header.uuid,
            base_generation: 0,
            target_generation: 1,
            page_count: 2,
            catalog_root: 0,
            header_slot: 1,
            header: header.encode(),
            pages: vec![],
        };
        let mut bytes = opendb_wal::encode(&batch).unwrap();
        bytes[100] ^= 1;
        let path = wal_path(&f.0).unwrap();
        fs::write(&path, &bytes).unwrap();
        drop(db);
        assert!(matches!(Storage::open(&f.0, 0), Err(Error::Corrupt(_))));
        assert_eq!(fs::read(&f.0).unwrap(), original);
        assert_eq!(fs::read(path).unwrap(), bytes);
    }

    #[test]
    fn unknown_required_wal_feature_is_rejected_before_replay() {
        let f = Fixture::new();
        let db = Storage::create(&f.0, 0).unwrap();
        let original = fs::read(&f.0).unwrap();
        let header = Header {
            uuid: db.info().uuid,
            features: 1u64 << 63,
            catalog_root: 0,
            generation: 1,
            page_count: 2,
            key_check: [0; 16],
        };
        let batch = Batch {
            uuid: header.uuid,
            base_generation: 0,
            target_generation: 1,
            page_count: 2,
            catalog_root: 0,
            header_slot: 1,
            header: header.encode(),
            pages: vec![],
        };
        let path = wal_path(&f.0).unwrap();
        fs::write(&path, opendb_wal::encode(&batch).unwrap()).unwrap();
        drop(db);
        assert!(matches!(Storage::open(&f.0, 0), Err(Error::Unsupported(_))));
        assert_eq!(fs::read(&f.0).unwrap(), original);
        assert!(fs::metadata(path).unwrap().len() > 0);
    }

    #[test]
    fn foreign_database_wal_is_rejected_without_modifying_file() {
        let f = Fixture::new();
        let db = Storage::create(&f.0, 0).unwrap();
        let original = fs::read(&f.0).unwrap();
        let header = Header {
            uuid: [99; 16],
            features: 0,
            catalog_root: 0,
            generation: 1,
            page_count: 2,
            key_check: [0; 16],
        };
        let batch = Batch {
            uuid: header.uuid,
            base_generation: 0,
            target_generation: 1,
            page_count: 2,
            catalog_root: 0,
            header_slot: 1,
            header: header.encode(),
            pages: vec![],
        };
        let path = wal_path(&f.0).unwrap();
        fs::write(path, opendb_wal::encode(&batch).unwrap()).unwrap();
        drop(db);
        let error = Storage::open(&f.0, 0)
            .err()
            .expect("foreign WAL must be rejected");
        assert!(
            matches!(error, Error::Corrupt(_)),
            "unexpected recovery error: {error:?}"
        );
        assert_eq!(fs::read(&f.0).unwrap(), original);
    }

    #[test]
    fn many_commits_read_latest_wal_pages_without_cache_or_main_file_writes() {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 0).unwrap();
        let original = fs::read(&f.0).unwrap();
        for n in 0..64u8 {
            let pages = BTreeMap::from([
                (2, Page::new(2, 9, vec![n; 2000]).unwrap()),
                (3, Page::new(3, 9, vec![63 - n; 2000]).unwrap()),
            ]);
            db.commit_pages(&pages, 4, 0).unwrap();
            assert_eq!(db.read_page(2).unwrap().payload, vec![n; 2000]);
            assert_eq!(db.read_page(3).unwrap().payload, vec![63 - n; 2000]);
            assert_eq!(db.cached_pages(), 0);
        }
        assert_eq!(db.info().generation, 64);
        assert_eq!(fs::read(&f.0).unwrap(), original);
        assert!(fs::metadata(wal_path(&f.0).unwrap()).unwrap().len() > 0);
        drop(db); // No close/checkpoint: recovery must obtain every commit from WAL.
        for _ in 0..2 {
            let mut reopened = Storage::open(&f.0, 0).unwrap();
            assert_eq!(reopened.info().generation, 64);
            assert_eq!(reopened.info().page_count, 4);
            assert_eq!(reopened.read_page(2).unwrap().payload, vec![63; 2000]);
            assert_eq!(reopened.read_page(3).unwrap().payload, vec![0; 2000]);
        }
    }

    #[test]
    fn multi_commit_checkpoint_recovers_at_each_torn_page_and_header_boundary() {
        for stage in [
            "mid_page_write",
            "after_page_write",
            "after_data_write",
            "mid_header_write",
            "after_header_write",
            "after_header_sync",
            "mid_mirror_write",
            "after_mirror_sync",
            "before_wal_clear",
            "after_wal_clear",
        ] {
            let f = Fixture::new();
            drop(Storage::create(&f.0, 0).unwrap());
            let child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "recovery::tests::child_multi_commit_crash",
                ])
                .env("OPENDB_TEST_PATH", &f.0)
                .env("OPENDB_CRASH_STAGE", stage)
                .output()
                .unwrap();
            assert_eq!(
                child.status.code(),
                Some(86),
                "{stage}: {}",
                String::from_utf8_lossy(&child.stderr)
            );
            for _ in 0..2 {
                let mut db = Storage::open(&f.0, 0).unwrap();
                assert_eq!(db.info().generation, 32, "{stage}");
                assert_eq!(db.read_page(2).unwrap().payload, vec![31; 2000], "{stage}");
                assert_eq!(db.read_page(3).unwrap().payload, vec![32; 2000], "{stage}");
            }
        }
    }

    #[test]
    fn checkpoint_preserves_the_only_matching_physical_header_until_new_state_is_durable() {
        for older_other_header in [false, true] {
            for stage in ["mid_header_write", "after_header_write", "mid_mirror_write"] {
                let f = Fixture::new();
                let mut db = Storage::create(&f.0, 0).unwrap();
                if older_other_header {
                    db.allocate_page().unwrap();
                    db.sync().unwrap();
                }
                let base_generation = db.info().generation;
                drop(db);
                if !older_other_header {
                    let mut bytes = fs::read(&f.0).unwrap();
                    bytes[0] ^= 1; // slot 1 is the sole valid physical base.
                    fs::write(&f.0, bytes).unwrap();
                }
                let child = Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--ignored",
                        "--exact",
                        "recovery::tests::child_multi_commit_crash",
                    ])
                    .env("OPENDB_TEST_PATH", &f.0)
                    .env("OPENDB_CRASH_STAGE", stage)
                    .output()
                    .unwrap();
                assert_eq!(
                    child.status.code(),
                    Some(86),
                    "{older_other_header}/{stage}: {}",
                    String::from_utf8_lossy(&child.stderr)
                );
                for _ in 0..2 {
                    let mut db = Storage::open(&f.0, 0).unwrap_or_else(|error| {
                        panic!("only matching physical header lost: {older_other_header}/{stage}: {error}")
                    });
                    assert_eq!(db.info().generation, base_generation + 32);
                    assert_eq!(db.read_page(2).unwrap().payload, vec![31; 2000]);
                    assert_eq!(db.read_page(3).unwrap().payload, vec![32; 2000]);
                }
            }
        }
    }

    #[test]
    #[ignore = "crash subprocess helper"]
    fn child_multi_commit_crash() {
        let path = std::env::var_os("OPENDB_TEST_PATH").unwrap();
        let mut db = Storage::open(path, 0).unwrap();
        for n in 0..32u8 {
            db.commit_pages(
                &BTreeMap::from([
                    (2, Page::new(2, 9, vec![n; 2000]).unwrap()),
                    (3, Page::new(3, 9, vec![n + 1; 2000]).unwrap()),
                ]),
                4,
                0,
            )
            .unwrap();
        }
        db.checkpoint().unwrap();
        panic!("configured checkpoint crash stage not reached");
    }

    #[test]
    fn checksummed_invalid_chains_and_foreign_streams_are_retained_without_replay() {
        for case in [
            "gap",
            "missing_page",
            "duplicate",
            "foreign",
            "unsupported",
            "downgrade",
        ] {
            let f = Fixture::new();
            let db = Storage::create(&f.0, 0).unwrap();
            let original = fs::read(&f.0).unwrap();
            let base = db.header.clone();
            drop(db);
            let mut header = base.clone();
            header.generation = 1;
            header.page_count = 3;
            header.features = if case == "downgrade" { 2 } else { 0 };
            let first = Batch {
                uuid: header.uuid,
                base_generation: 0,
                target_generation: 1,
                page_count: 3,
                catalog_root: 0,
                header_slot: 1,
                header: header.encode(),
                pages: vec![(
                    2,
                    Page::new(2, 9, b"first".to_vec())
                        .unwrap()
                        .encode()
                        .unwrap(),
                )],
            };
            let mut second = first.clone();
            second.base_generation = if case == "gap" { 2 } else { 1 };
            second.target_generation = second.base_generation + 1;
            header.generation = second.target_generation;
            match case {
                "foreign" => {
                    header.uuid = [9; 16];
                    second.uuid = header.uuid;
                }
                "missing_page" => {
                    header.page_count = 4;
                    second.page_count = 4;
                }
                "duplicate" => {
                    second.pages.push(second.pages[0]);
                }
                "unsupported" => header.features = 1u64 << 63,
                "downgrade" => header.features = 0,
                _ => {}
            }
            second.header = header.encode();
            let mut bytes = opendb_wal::encode_stream_header(&base.encode());
            for batch in [first, second] {
                bytes.extend_from_slice(
                    &opendb_wal::wrap_frame(&opendb_wal::encode(&batch).unwrap()).unwrap(),
                );
            }
            let path = wal_path(&f.0).unwrap();
            fs::write(&path, &bytes).unwrap();
            assert!(Storage::open(&f.0, 0).is_err(), "{case}");
            assert_eq!(fs::read(&f.0).unwrap(), original, "{case}");
            assert_eq!(fs::read(path).unwrap(), bytes, "{case}");
        }
    }

    #[test]
    fn threshold_checkpoint_bounds_wal_and_raw_mutations_do_not_resurrect_old_images() {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 0).unwrap();
        let rounds =
            u8::try_from(crate::WAL_CHECKPOINT_BYTES / (128 * (PAGE_SIZE + 8)) + 3).unwrap();
        for n in 0..rounds {
            let pages = (2..130)
                .map(|id| (id, Page::new(id, 9, vec![n; 2000]).unwrap()))
                .collect();
            db.commit_pages(&pages, 130, 0).unwrap();
            assert!(
                fs::metadata(wal_path(&f.0).unwrap()).unwrap().len()
                    <= crate::WAL_CHECKPOINT_BYTES as u64
            );
        }
        let physical = fs::read(&f.0).unwrap();
        let header = Header::decode(physical[..PAGE_SIZE].try_into().unwrap()).unwrap();
        assert!(header.generation > 0 && header.generation < db.info().generation);
        for id in 2..130 {
            assert_eq!(db.read_page(id).unwrap().payload, vec![rounds - 1; 2000]);
        }
        db.write_page(&Page::new(2, 9, b"raw replacement".to_vec()).unwrap())
            .unwrap();
        let extra = db.allocate_page().unwrap();
        assert_eq!(extra, 130);
        db.set_catalog_root(3).unwrap();
        db.sync().unwrap();
        drop(db);
        let mut reopened = Storage::open(&f.0, 0).unwrap();
        assert_eq!(reopened.info().catalog_root, 3);
        assert_eq!(reopened.info().page_count, 131);
        assert_eq!(reopened.read_page(2).unwrap().payload, b"raw replacement");
        assert_eq!(
            reopened.read_page(129).unwrap().payload,
            vec![rounds - 1; 2000]
        );
    }

    #[test]
    fn incomplete_append_preserves_all_preceding_commits() {
        for tail_bytes in [0, 7, 27, 28, 80, 4096, 8000] {
            let f = Fixture::new();
            let mut db = Storage::create(&f.0, 0).unwrap();
            for n in 0..3u8 {
                db.commit_pages(
                    &BTreeMap::from([(2, Page::new(2, 9, vec![n]).unwrap())]),
                    3,
                    0,
                )
                .unwrap();
            }
            let mut target = db.header.clone();
            target.generation += 1;
            let batch = Batch {
                uuid: target.uuid,
                base_generation: 3,
                target_generation: 4,
                page_count: 3,
                catalog_root: 0,
                header_slot: 1 - db.active_header,
                header: target.encode(),
                pages: vec![(
                    2,
                    Page::new(2, 9, b"uncommitted".to_vec())
                        .unwrap()
                        .encode()
                        .unwrap(),
                )],
            };
            let frame = opendb_wal::wrap_frame(&opendb_wal::encode(&batch).unwrap()).unwrap();
            assert!(tail_bytes < frame.len());
            let path = db.wal_path.clone();
            drop(db);
            let mut wal = OpenOptions::new().append(true).open(&path).unwrap();
            wal.write_all(&frame[..tail_bytes]).unwrap();
            wal.sync_all().unwrap();
            drop(wal);
            let mut reopened = Storage::open(&f.0, 0).unwrap();
            assert_eq!(reopened.info().generation, 3, "tail {tail_bytes}");
            assert_eq!(reopened.read_page(2).unwrap().payload, vec![2]);
        }
    }

    #[test]
    fn corruption_of_an_earlier_commit_is_rejected_before_any_replay() {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 0).unwrap();
        let original = fs::read(&f.0).unwrap();
        for n in 0..3u8 {
            db.commit_pages(
                &BTreeMap::from([(2, Page::new(2, 9, vec![n]).unwrap())]),
                3,
                0,
            )
            .unwrap();
        }
        let path = db.wal_path.clone();
        drop(db);
        let mut bytes = fs::read(&path).unwrap();
        bytes[opendb_wal::STREAM_HEADER_SIZE + opendb_wal::ENVELOPE_SIZE + 100] ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert!(matches!(Storage::open(&f.0, 0), Err(Error::Corrupt(_))));
        assert_eq!(fs::read(&f.0).unwrap(), original);
        assert_eq!(fs::read(path).unwrap(), bytes);
    }

    #[test]
    fn checkpoint_validates_uncached_wal_and_poisoning_preserves_recovery_evidence() {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 4).unwrap();
        db.commit_pages(
            &BTreeMap::from([(2, Page::new(2, 9, b"cached".to_vec()).unwrap())]),
            3,
            0,
        )
        .unwrap();
        let original = fs::read(&f.0).unwrap();
        let mut bytes = fs::read(&db.wal_path).unwrap();
        let index = db.wal.as_ref().unwrap().pages[&2] as usize + 40;
        bytes[index] ^= 1;
        fs::write(&db.wal_path, &bytes).unwrap();
        assert_eq!(db.read_page(2).unwrap().payload, b"cached");
        assert!(matches!(db.checkpoint(), Err(Error::Corrupt(_))));
        assert!(db.read_page(2).is_err());
        assert_eq!(fs::read(&f.0).unwrap(), original);
        assert_eq!(fs::read(&db.wal_path).unwrap(), bytes);
    }

    #[test]
    fn multi_commit_replay_handles_new_header_persisted_before_any_data_pages() {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 0).unwrap();
        for n in 0..3u8 {
            db.commit_pages(
                &BTreeMap::from([
                    (2, Page::new(2, 9, vec![n; 1000]).unwrap()),
                    (3, Page::new(3, 9, vec![n + 1; 1000]).unwrap()),
                ]),
                4,
                0,
            )
            .unwrap();
        }
        let target = db.header.encode();
        let slot = db.active_header as usize;
        drop(db);
        let mut physical = fs::read(&f.0).unwrap();
        assert_eq!(physical.len(), 2 * PAGE_SIZE);
        physical[slot * PAGE_SIZE..(slot + 1) * PAGE_SIZE].copy_from_slice(&target);
        fs::write(&f.0, &physical).unwrap();
        for _ in 0..2 {
            let mut db = Storage::open(&f.0, 0).unwrap();
            assert_eq!(db.info().generation, 3);
            assert_eq!(db.read_page(2).unwrap().payload, vec![2; 1000]);
            assert_eq!(db.read_page(3).unwrap().payload, vec![3; 1000]);
        }
    }
}
