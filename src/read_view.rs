use crate::{
    range::{IterState, TreeIter},
    version::{SuperVersion, Version},
    AnyTree, BlobTree, InternalValue, Memtable, SeqNo, Tree, UserKey, UserValue,
};
use std::{ops::RangeBounds, sync::Arc};

/// One stored value or deletion. An absent record is a missing key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    /// The original user key.
    pub key: UserKey,
    /// The stored value. `None` denotes a deletion.
    pub value: Option<UserValue>,
}

impl Record {
    fn resolve(tree: &AnyTree, version: &Version, entry: InternalValue) -> crate::Result<Self> {
        if entry.is_tombstone() {
            return Ok(Self {
                key: entry.key.user_key,
                value: None,
            });
        }
        let (key, value) = match tree {
            AnyTree::Standard(_) => (entry.key.user_key, entry.value),
            AnyTree::Blob(tree) => tree.resolve_record(version, entry)?,
        };
        Ok(Self {
            key,
            value: Some(value),
        })
    }
}

/// A lazy record. Blob records retain their tree and captured disk version.
pub struct RecordGuard {
    blob: Option<(BlobTree, Version)>,
    entry: InternalValue,
}

impl RecordGuard {
    /// Returns the key without loading a blob value.
    #[must_use]
    pub fn key(&self) -> &UserKey {
        &self.entry.key.user_key
    }

    /// Returns whether this record deletes the key, without loading its value.
    #[must_use]
    pub fn is_deleted(&self) -> bool {
        self.entry.is_tombstone()
    }

    /// Loads the selected record from the captured version.
    ///
    /// # Errors
    /// Returns an error if a blob read fails.
    pub fn into_inner(self) -> crate::Result<Record> {
        match self.blob {
            Some((tree, version)) => Record::resolve(&AnyTree::Blob(tree), &version, self.entry),
            None => Ok(Record {
                value: (!self.entry.is_tombstone()).then_some(self.entry.value),
                key: self.entry.key.user_key,
            }),
        }
    }
}

/// A pinned native structure with a separate exclusive value visibility cut.
/// The caller must protect the cut before capture and admit only available history.
#[derive(Clone)]
pub struct ReadView {
    tree: AnyTree,
    version: SuperVersion,
    cut: SeqNo,
    ephemeral: Option<(Arc<Memtable>, SeqNo)>,
}

impl ReadView {
    pub(crate) fn new(tree: AnyTree, version: SuperVersion, cut: SeqNo) -> Self {
        Self {
            tree,
            version,
            cut,
            ephemeral: None,
        }
    }

    /// Adds a native transaction overlay at its captured local visibility cut.
    /// The base view keeps its original cut and structure.
    /// Overlay sequence numbers must sort after all base sequence numbers.
    #[must_use]
    pub fn with_overlay(mut self, memtable: Arc<Memtable>, cut: SeqNo) -> Self {
        self.ephemeral = Some((memtable, cut));
        self
    }

    /// Returns the exclusive value visibility cut.
    #[must_use]
    pub const fn cut(&self) -> SeqNo {
        self.cut
    }

    /// Reads one value or deletion through the native index.
    ///
    /// # Errors
    /// Returns an error if the index or blob read fails.
    pub fn get(&self, key: impl AsRef<[u8]>) -> crate::Result<Option<Record>> {
        if let Some((memtable, cut)) = &self.ephemeral {
            if let Some(entry) = memtable.get(key.as_ref(), *cut) {
                return Record::resolve(&self.tree, &self.version.version, entry).map(Some);
            }
        }
        Tree::read_entry_from_version(&self.version, key.as_ref(), self.cut)?
            .map(|entry| Record::resolve(&self.tree, &self.version.version, entry))
            .transpose()
    }

    /// Scans records and deletions without loading unselected blob values.
    #[must_use]
    pub fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        range: R,
    ) -> Box<dyn DoubleEndedIterator<Item = crate::Result<RecordGuard>> + Send> {
        let (bounds, empty) = Tree::range_bounds_to_owned_bounds(&range);
        if empty {
            return Box::new(std::iter::empty());
        }
        let state = IterState {
            version: self.version.clone(),
            ephemeral: self.ephemeral.clone(),
        };
        let blob = match &self.tree {
            AnyTree::Standard(_) => None,
            AnyTree::Blob(tree) => Some((tree.clone(), self.version.version.clone())),
        };
        Box::new(
            TreeIter::create_records(state, bounds, self.cut).map(move |entry| {
                entry.map(|entry| RecordGuard {
                    blob: blob.clone(),
                    entry,
                })
            }),
        )
    }

    /// Scans keys that start with the prefix, including deletion records.
    #[must_use]
    pub fn prefix(
        &self,
        prefix: impl AsRef<[u8]>,
    ) -> Box<dyn DoubleEndedIterator<Item = crate::Result<RecordGuard>> + Send> {
        self.range(crate::range::prefix_to_range(prefix.as_ref()))
    }

    /// Scans all records, including deletion records.
    #[must_use]
    pub fn iter(&self) -> Box<dyn DoubleEndedIterator<Item = crate::Result<RecordGuard>> + Send> {
        self.range::<&[u8], _>(..)
    }
}

impl IntoIterator for &ReadView {
    type Item = crate::Result<RecordGuard>;
    type IntoIter = Box<dyn DoubleEndedIterator<Item = Self::Item> + Send>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
