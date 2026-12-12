//! Bounded read-only mmap view over committed `PAGE_SIZE` database pages.

use crate::PAGE_SIZE;
use opendb_common::{PageId, Result};
use std::fs::File;
#[cfg(all(unix, target_pointer_width = "64"))]
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(all(unix, target_pointer_width = "64"))]
pub(crate) struct ReadOnlyMmap {
    ptr: core::ptr::NonNull<u8>,
    mapped_len: usize,
    page_count: u64,
    validated_bits: Vec<AtomicU64>,
}

#[cfg(all(unix, target_pointer_width = "64"))]
#[allow(unsafe_code)]
// SAFETY: ReadOnlyMmap exposes only shared immutable slices of an OS read-only
// file mapping while Storage holds &mut self for any remap/munmap/close.
unsafe impl Send for ReadOnlyMmap {}

#[cfg(all(unix, target_pointer_width = "64"))]
#[allow(unsafe_code)]
// SAFETY: Simultaneous shared readers only read immutable PROT_READ memory.
unsafe impl Sync for ReadOnlyMmap {}

#[cfg(all(unix, target_pointer_width = "64"))]
impl ReadOnlyMmap {
    const PROT_READ: i32 = 0x01;
    const MAP_SHARED: i32 = 0x0001;
    const MAP_FAILED: *mut core::ffi::c_void = (-1isize) as *mut core::ffi::c_void;

    #[allow(unsafe_code)]
    pub(crate) fn map_committed(file: &File, page_count: u64) -> Option<Self> {
        use std::os::fd::AsRawFd;

        if page_count <= 2 {
            return None;
        }
        let byte_len = page_count.checked_mul(PAGE_SIZE as u64)?;
        let mapped_len = usize::try_from(byte_len).ok()?;
        if mapped_len == 0 || mapped_len > isize::MAX as usize {
            return None;
        }
        let file_len = file.metadata().ok()?.len();
        if file_len < byte_len {
            return None;
        }

        #[allow(unsafe_code)]
        unsafe extern "C" {
            fn mmap(
                addr: *mut core::ffi::c_void,
                len: usize,
                prot: i32,
                flags: i32,
                fd: i32,
                offset: i64,
            ) -> *mut core::ffi::c_void;
        }

        // SAFETY: Valid open fd, byte_len verified against metadata().len(),
        // read-only PROT_READ | MAP_SHARED mapping dropped before LockedFile.
        let ptr = unsafe {
            mmap(
                core::ptr::null_mut(),
                mapped_len,
                Self::PROT_READ,
                Self::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == Self::MAP_FAILED || ptr.is_null() {
            return None;
        }
        let ptr = core::ptr::NonNull::new(ptr.cast::<u8>())?;
        let words = usize::try_from(page_count).ok()?.div_ceil(64);
        Some(Self {
            ptr,
            mapped_len,
            page_count,
            validated_bits: (0..words).map(|_| AtomicU64::new(0)).collect(),
        })
    }

    #[inline]
    pub(crate) fn is_validated(&self, id: PageId) -> bool {
        let idx = (id as usize) >> 6;
        let bit = 1u64 << (id & 63);
        self.validated_bits
            .get(idx)
            .is_some_and(|word| (word.load(Ordering::Relaxed) & bit) != 0)
    }

    #[inline]
    pub(crate) fn mark_validated(&self, id: PageId) {
        let idx = (id as usize) >> 6;
        if let Some(word) = self.validated_bits.get(idx) {
            word.fetch_or(1u64 << (id & 63), Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn validated_payload(&self, id: PageId) -> Option<Result<(u16, &[u8])>> {
        if id < 2 || id >= self.page_count {
            return None;
        }
        if !self.is_validated(id) {
            let slice = self.page_slice(id)?;
            if let Err(err) = crate::format::Page::validate_slice(slice, id) {
                return Some(Err(err));
            }
            self.mark_validated(id);
        }
        let slice = self.page_slice(id)?;
        let (kind, len) = match crate::format::Page::validated_header(slice, id) {
            Ok(meta) => meta,
            Err(err) => return Some(Err(err)),
        };
        Some(Ok((kind, &slice[32..32 + len])))
    }

    #[inline]
    #[allow(unsafe_code)]
    pub(crate) fn page_slice(&self, id: PageId) -> Option<&[u8; PAGE_SIZE]> {
        if id < 2 || id >= self.page_count {
            return None;
        }
        let offset = usize::try_from(id).ok()?.checked_mul(PAGE_SIZE)?;
        if offset.checked_add(PAGE_SIZE)? > self.mapped_len {
            return None;
        }
        // SAFETY: `offset + PAGE_SIZE <= self.mapped_len`, `ptr` is OS page aligned
        // (multiple of 4096), points to valid PROT_READ memory for `&self`.
        let page_ptr = unsafe { self.ptr.as_ptr().add(offset).cast::<[u8; PAGE_SIZE]>() };
        Some(unsafe { &*page_ptr })
    }
}

#[cfg(all(unix, target_pointer_width = "64"))]
impl Drop for ReadOnlyMmap {
    #[allow(unsafe_code)]
    fn drop(&mut self) {
        #[allow(unsafe_code)]
        unsafe extern "C" {
            fn munmap(addr: *mut core::ffi::c_void, len: usize) -> i32;
        }
        // SAFETY: `self.ptr` and `self.mapped_len` come from a live `mmap` call.
        unsafe {
            let _ = munmap(
                self.ptr.as_ptr().cast::<core::ffi::c_void>(),
                self.mapped_len,
            );
        }
    }
}

#[cfg(not(all(unix, target_pointer_width = "64")))]
pub(crate) struct ReadOnlyMmap;

#[cfg(not(all(unix, target_pointer_width = "64")))]
#[allow(dead_code)]
impl ReadOnlyMmap {
    pub(crate) fn map_committed(_file: &File, _page_count: u64) -> Option<Self> {
        None
    }

    #[inline]
    pub(crate) fn is_validated(&self, _id: PageId) -> bool {
        false
    }

    #[inline]
    pub(crate) fn mark_validated(&self, _id: PageId) {}

    #[inline]
    pub(crate) fn validated_payload(&self, _id: PageId) -> Option<Result<(u16, &[u8])>> {
        None
    }

    #[inline]
    pub(crate) fn page_slice(&self, _id: PageId) -> Option<&[u8; PAGE_SIZE]> {
        None
    }
}
