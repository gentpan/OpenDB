//! Transactional free-page pool stored as a linked list of `FREELIST_PAGE_KIND` pages.
use crate::{Error, Page, PageId, PageStore, Result};
use opendb_column::FREELIST_PAGE_KIND;
use opendb_common::Decoder;
use opendb_storage::MAX_PAYLOAD;

const HEADER: usize = 16;
pub(crate) const FREELIST_CAP: usize = (MAX_PAYLOAD - HEADER) / 8;

#[derive(Clone, Debug)]
pub(crate) struct FreelistHead {
    pub page_id: PageId,
    pub next: PageId,
    pub pages: Vec<PageId>,
    pub dirty: bool,
}

impl FreelistHead {
    pub fn decode(page: &Page) -> Result<Self> {
        if page.kind != FREELIST_PAGE_KIND {
            return Err(Error::Corrupt("not a freelist page".into()));
        }
        let mut d = Decoder::new(&page.payload);
        if d.take(4)? != b"FRL1" {
            return Err(Error::Corrupt("freelist page magic".into()));
        }
        let next = d.u64()?;
        let count = d.u16()? as usize;
        if d.u16()? != 0 || next == 1 || count > FREELIST_CAP {
            return Err(Error::Corrupt("freelist page header".into()));
        }
        let mut pages = Vec::with_capacity(count);
        for _ in 0..count {
            let id = d.u64()?;
            if id < 2 {
                return Err(Error::Corrupt("invalid freed page ID".into()));
            }
            pages.push(id);
        }
        d.finish()?;
        Ok(Self {
            page_id: page.id,
            next,
            pages,
            dirty: false,
        })
    }

    pub fn encode(&self) -> Result<Page> {
        let mut payload = Vec::with_capacity(HEADER + self.pages.len() * 8);
        payload.extend_from_slice(b"FRL1");
        payload.extend_from_slice(&self.next.to_le_bytes());
        payload.extend_from_slice(&(self.pages.len() as u16).to_le_bytes());
        payload.extend_from_slice(&0u16.to_le_bytes());
        for &id in &self.pages {
            payload.extend_from_slice(&id.to_le_bytes());
        }
        Page::new(self.page_id, FREELIST_PAGE_KIND, payload)
    }
}

/// Walk the entire freelist chain for integrity validation (`db.check()`).
pub(crate) fn collect_all(
    store: &mut impl PageStore,
    root: PageId,
    page_count: u64,
) -> Result<std::collections::HashSet<PageId>> {
    let mut all = std::collections::HashSet::new();
    let mut cur = root;
    let mut seen_nodes = std::collections::HashSet::new();
    while cur != 0 {
        if cur < 2 || cur >= page_count || !seen_nodes.insert(cur) || !all.insert(cur) {
            return Err(Error::Corrupt("freelist node cycle or out of range".into()));
        }
        let page = store.read_page(cur)?;
        let head = FreelistHead::decode(&page)?;
        for &id in &head.pages {
            if id < 2 || id >= page_count || !all.insert(id) {
                return Err(Error::Corrupt(
                    "duplicate or out-of-range freed page ID".into(),
                ));
            }
        }
        cur = head.next;
    }
    Ok(all)
}
