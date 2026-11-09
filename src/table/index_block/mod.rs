// Copyright (c) 2025-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

mod block_handle;
mod iter;

pub use block_handle::{BlockHandle, KeyedBlockHandle};
pub use iter::Iter;

use super::{
    block::{BlockOffset, Encoder, Trailer},
    Block,
};
use crate::Slice;
use crate::{
    table::{
        block::{Decoder, ParsedItem},
        util::{compare_prefixed_slice, SliceIndexes},
    },
    SeqNo,
};

#[derive(Debug)]
pub struct IndexBlockParsedItem {
    pub offset: BlockOffset,
    pub size: u32,
    pub prefix: Option<SliceIndexes>,
    pub end_key: SliceIndexes,
    pub seqno: SeqNo,
}

impl IndexBlockParsedItem {
    #[expect(
        clippy::indexing_slicing,
        reason = "keep key bounds checks before block I/O"
    )]
    pub(crate) fn handle(&self, bytes: &[u8]) -> BlockHandle {
        if let Some(prefix) = &self.prefix {
            let _ = &bytes[prefix.0..prefix.1];
        }
        let _ = &bytes[self.end_key.0..self.end_key.1];
        BlockHandle::new(self.offset, self.size)
    }
}

impl ParsedItem<KeyedBlockHandle> for IndexBlockParsedItem {
    #[expect(
        clippy::indexing_slicing,
        reason = "keep checked native index key ranges"
    )]
    fn compare_key(&self, needle: &[u8], bytes: &[u8]) -> std::cmp::Ordering {
        if let Some(prefix) = &self.prefix {
            let prefix = &bytes[prefix.0..prefix.1];
            let rest_key = &bytes[self.end_key.0..self.end_key.1];
            compare_prefixed_slice(prefix, rest_key, needle)
        } else {
            let key = &bytes[self.end_key.0..self.end_key.1];
            key.cmp(needle)
        }
    }

    fn key_offset(&self) -> usize {
        self.end_key.0
    }

    fn materialize(&self, bytes: &Slice) -> KeyedBlockHandle {
        // NOTE: We consider the prefix and key slice indexes to be trustworthy
        #[expect(clippy::indexing_slicing)]
        let key = if let Some(prefix) = &self.prefix {
            let prefix_key = &bytes[prefix.0..prefix.1];
            let rest_key = &bytes[self.end_key.0..self.end_key.1];
            Slice::fused(prefix_key, rest_key)
        } else {
            bytes.slice(self.end_key.0..self.end_key.1)
        };

        KeyedBlockHandle::new(key, self.seqno, BlockHandle::new(self.offset, self.size))
    }
}

/// Block that contains block handles (file offset + size)
#[derive(Clone)]
pub struct IndexBlock {
    pub inner: Block,
}

impl IndexBlock {
    #[must_use]
    pub fn new(inner: Block) -> Self {
        Self { inner }
    }

    /// Accesses the inner raw bytes
    #[must_use]
    pub fn as_slice(&self) -> &Slice {
        &self.inner.data
    }

    /// Returns the number of items in the block.
    #[must_use]
    #[expect(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        Trailer::new(&self.inner).item_count()
    }

    #[must_use]
    #[expect(clippy::iter_without_into_iter)]
    pub fn iter(&self) -> Iter<'_> {
        Iter::new(Decoder::<KeyedBlockHandle, IndexBlockParsedItem>::new(
            &self.inner,
        ))
    }

    pub fn encode_into_vec(items: &[KeyedBlockHandle]) -> crate::Result<Vec<u8>> {
        let mut buf = vec![];

        Self::encode_into(&mut buf, items)?;

        Ok(buf)
    }

    /// Builds an index block.
    ///
    /// # Panics
    ///
    /// Panics if the given item array if empty.
    pub fn encode_into(writer: &mut Vec<u8>, items: &[KeyedBlockHandle]) -> crate::Result<()> {
        #[expect(clippy::expect_used)]
        let first_key = items.first().expect("chunk should not be empty").end_key();

        let mut serializer = Encoder::<'_, BlockOffset, KeyedBlockHandle>::new(
            writer,
            items.len(),
            1,   // hard-coded for now, TODO: see https://github.com/fjall-rs/lsm-tree/issues/184
            0.0, // Index blocks do not support hash index
            first_key,
        );

        for item in items {
            serializer.write(item)?;
        }

        serializer.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrowed_handles_keep_bounds() {
        let bytes: Slice = b"abcdef".into();
        for (prefix, end_key, expected) in [
            (None, SliceIndexes(1, 4), &b"bcd"[..]),
            (Some(SliceIndexes(0, 2)), SliceIndexes(3, 6), &b"abdef"[..]),
        ] {
            let item = IndexBlockParsedItem {
                offset: BlockOffset(17),
                size: 4096,
                prefix,
                end_key,
                seqno: 3,
            };
            let handle = item.handle(&bytes);
            assert_eq!(*handle.offset(), 17);
            assert_eq!(handle.size(), 4096);
            assert_eq!(item.materialize(&bytes).end_key().as_ref(), expected);
            for needle in [&b""[..], &b"ab"[..], expected, &b"xyz"[..], &b"\xff"[..]] {
                assert_eq!(item.compare_key(needle, &bytes), expected.cmp(needle));
            }
        }
        for (prefix, end_key) in [
            (None, SliceIndexes(6, 5)),
            (None, SliceIndexes(0, 7)),
            (Some(SliceIndexes(3, 1)), SliceIndexes(0, 2)),
            (Some(SliceIndexes(0, 7)), SliceIndexes(0, 2)),
            (Some(SliceIndexes(0, 1)), SliceIndexes(5, 4)),
            (Some(SliceIndexes(0, 1)), SliceIndexes(0, 7)),
        ] {
            let item = IndexBlockParsedItem {
                offset: BlockOffset(17),
                size: 4096,
                prefix,
                end_key,
                seqno: 3,
            };
            assert!(std::panic::catch_unwind(|| item.materialize(&bytes)).is_err());
            assert!(std::panic::catch_unwind(|| item.handle(&bytes)).is_err());
            assert!(std::panic::catch_unwind(|| item.compare_key(b"key", &bytes)).is_err());
        }
    }
}
