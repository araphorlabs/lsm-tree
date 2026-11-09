use lsm_tree::{
    AbstractTree, Config, Guard, KvSeparationOptions, Record, Retention, SequenceNumberCounter,
    Slice,
};
use std::{
    ops::Bound::{Excluded, Included},
    sync::Arc,
};

#[test]
fn pinned_records_keep_deletion_and_blob_state() -> lsm_tree::Result<()> {
    for blob in [false, true] {
        let dir = lsm_tree::get_tmp_folder();
        let sequence = SequenceNumberCounter::default();
        let retained = Arc::new(Retention::default());
        retained.replace([0..]);
        let tree = Config::new(&dir, sequence.clone(), SequenceNumberCounter::default())
            .retain_versions(retained.clone())
            .with_kv_separation(blob.then(KvSeparationOptions::default))
            .open()?;
        let old = Slice::from(vec![b'A'; 4096]);
        let new = Slice::from(vec![b'B'; 4096]);
        tree.insert("p/a", old.clone(), sequence.next());
        tree.insert("p/b", [], sequence.next());
        tree.insert("p/c", old.clone(), sequence.next());
        let first = sequence.get();
        tree.flush_active_memtable(u64::MAX)?;
        let before = tree.read_view(first);
        assert_eq!(before.cut(), first);
        assert_eq!(before.get("missing")?, None);
        assert_eq!(
            before.get("p/b")?,
            Some(Record {
                key: b"p/b".as_slice().into(),
                value: Some([].as_slice().into())
            })
        );

        tree.remove("p/a", sequence.next());
        tree.insert("p/c", new.clone(), sequence.next());
        let deleted = sequence.get();
        tree.flush_active_memtable(u64::MAX)?;
        let after = tree.read_view(deleted);
        assert_eq!(
            after.get("p/a")?,
            Some(Record {
                key: b"p/a".as_slice().into(),
                value: None
            })
        );
        assert_eq!(tree.get("p/a", deleted)?, None);
        assert_eq!(tree.len(deleted, None)?, 2);

        tree.insert("p/a", new.clone(), sequence.next());
        let head = sequence.get();
        tree.flush_active_memtable(u64::MAX)?;
        tree.major_compact(u64::MAX, u64::MAX)?;
        let current = tree.read_view(head);
        assert_eq!(
            current.get("p/a")?.and_then(|record| record.value),
            Some(new.clone())
        );
        assert_eq!(
            before.get("p/a")?.and_then(|record| record.value),
            Some(old.clone())
        );
        assert!(after
            .get("p/a")?
            .is_some_and(|record| record.value.is_none()));
        assert!(tree.read_view(0).iter().next().is_none());

        let expected = vec![
            Record {
                key: b"p/a".as_slice().into(),
                value: None,
            },
            Record {
                key: b"p/b".as_slice().into(),
                value: Some([].as_slice().into()),
            },
            Record {
                key: b"p/c".as_slice().into(),
                value: Some(new.clone()),
            },
        ];
        let records = (&after)
            .into_iter()
            .map(|record| record?.into_inner())
            .collect::<lsm_tree::Result<Vec<_>>>()?;
        assert_eq!(records, expected);
        let reverse = after
            .prefix("p/")
            .rev()
            .map(|record| record?.into_inner())
            .collect::<lsm_tree::Result<Vec<_>>>()?;
        assert_eq!(reverse, expected.iter().rev().cloned().collect::<Vec<_>>());
        let mut mixed = after.prefix("p/");
        let first_record = mixed.next().expect("record")?;
        assert_eq!(first_record.key().as_ref(), b"p/a");
        assert!(first_record.is_deleted());
        assert_eq!(
            mixed.next_back().expect("record")?.into_inner()?,
            expected[2]
        );
        assert_eq!(mixed.next().expect("record")?.into_inner()?, expected[1]);
        assert!(mixed.next().is_none());
        assert!(mixed.next_back().is_none());
        let bounded = after
            .range::<&[u8], _>((Excluded(b"p/a".as_slice()), Included(b"p/b".as_slice())))
            .map(|record| record?.into_inner())
            .collect::<lsm_tree::Result<Vec<_>>>()?;
        assert_eq!(bounded, vec![expected[1].clone()]);
        assert!(after
            .range::<&[u8], _>(b"z".as_slice()..b"a".as_slice())
            .next()
            .is_none());
        assert!(after
            .range::<&[u8], _>((Excluded(b"p/a".as_slice()), Included(b"p/a".as_slice())))
            .next()
            .is_none());

        let mut iterator = before.prefix("p/");
        let detached = iterator.next().expect("record")?;
        assert!(!detached.is_deleted());
        retained.replace(std::iter::empty::<std::ops::RangeFull>());
        tree.major_compact(u64::MAX, u64::MAX)?;
        tree.major_compact(u64::MAX, u64::MAX)?;
        assert_eq!(
            before.get("p/a")?.and_then(|record| record.value),
            Some(old.clone())
        );
        assert_eq!(tree.tombstone_count(), 0);
        drop(before);
        drop(after);
        drop(current);
        drop(first_record);
        drop(mixed);
        drop(tree);
        assert_eq!(
            iterator.next_back().expect("record")?.into_inner()?.value,
            Some(old.clone())
        );
        drop(iterator);
        assert_eq!(detached.key().as_ref(), b"p/a");
        let loaded = std::thread::spawn(move || detached.into_inner())
            .join()
            .expect("guard reader")?;
        assert_eq!(loaded.value, Some(old));

        let tree = Config::new(
            &dir,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .retain_versions(Arc::new(Retention::default()))
        .with_kv_separation(blob.then(KvSeparationOptions::default))
        .open()?;
        assert_eq!(
            tree.read_view(head)
                .get("p/a")?
                .and_then(|record| record.value),
            Some(new)
        );
    }
    Ok(())
}

#[test]
fn active_records_keep_mvcc_visibility() -> lsm_tree::Result<()> {
    for blob in [false, true] {
        let dir = lsm_tree::get_tmp_folder();
        let sequence = SequenceNumberCounter::default();
        let tree = Config::new(&dir, sequence.clone(), SequenceNumberCounter::default())
            .with_kv_separation(blob.then(KvSeparationOptions::default))
            .open()?;
        for (key, value) in [("a", "old"), ("b", ""), ("c", "last")] {
            tree.insert(key, value, sequence.next());
        }
        let first = sequence.get();
        tree.insert("a", "new", sequence.next());
        tree.remove("b", sequence.next());
        tree.remove_weak("c", sequence.next());
        tree.insert("d", "end", sequence.next());
        for (cut, values) in [
            (
                first,
                vec![("a", Some("old")), ("b", Some("")), ("c", Some("last"))],
            ),
            (
                sequence.get(),
                vec![
                    ("a", Some("new")),
                    ("b", None),
                    ("c", None),
                    ("d", Some("end")),
                ],
            ),
        ] {
            let expected: Vec<_> = values
                .into_iter()
                .map(|(key, value)| Record {
                    key: key.into(),
                    value: value.map(Into::into),
                })
                .collect();
            let view = tree.read_view(cut);
            let forward = view
                .iter()
                .map(|record| record?.into_inner())
                .collect::<lsm_tree::Result<Vec<_>>>()?;
            assert_eq!(forward, expected);
            let reverse = view
                .iter()
                .rev()
                .map(|record| record?.into_inner())
                .collect::<lsm_tree::Result<Vec<_>>>()?;
            assert_eq!(reverse, expected.iter().rev().cloned().collect::<Vec<_>>());
            let mut mixed = view.iter();
            let mut remaining = std::collections::VecDeque::from(expected.clone());
            while !remaining.is_empty() {
                assert_eq!(
                    mixed
                        .next()
                        .transpose()?
                        .map(|record| record.into_inner())
                        .transpose()?,
                    remaining.pop_front()
                );
                assert_eq!(
                    mixed
                        .next_back()
                        .transpose()?
                        .map(|record| record.into_inner())
                        .transpose()?,
                    remaining.pop_back()
                );
            }
            assert!(mixed.next().is_none());
            assert!(mixed.next_back().is_none());
            let values = tree
                .iter(cut, None)
                .map(|record| {
                    let (key, value) = record.into_inner()?;
                    Ok(Record {
                        key,
                        value: Some(value),
                    })
                })
                .collect::<lsm_tree::Result<Vec<_>>>()?;
            assert_eq!(
                values,
                expected
                    .into_iter()
                    .filter(|record| record.value.is_some())
                    .collect::<Vec<_>>()
            );
        }
    }
    Ok(())
}

#[test]
fn overlay_cut_stays_with_each_read() -> lsm_tree::Result<()> {
    use lsm_tree::{InternalValue, Memtable, ValueType};
    let dir = lsm_tree::get_tmp_folder();
    let sequence = SequenceNumberCounter::default();
    let tree = Config::new(&dir, sequence.clone(), SequenceNumberCounter::default())
        .retain_versions(Arc::new(Retention::default()))
        .open()?;
    tree.insert("a", "base", sequence.next());
    tree.insert("b", "base", sequence.next());
    let base = tree.read_view(sequence.get());
    let writes = Arc::new(Memtable::new(0));
    let local = 0x8000_0000_0000_0000;
    writes.insert(InternalValue::from_components(
        "a",
        "first",
        local,
        ValueType::Value,
    ));
    writes.insert(InternalValue::new_tombstone("b", local + 1));
    let first = base.clone().with_overlay(writes.clone(), local + 2);
    let mut held = first.iter();
    writes.insert(InternalValue::from_components(
        "a",
        "later",
        local + 2,
        ValueType::Value,
    ));
    writes.insert(InternalValue::from_components(
        "b",
        "",
        local + 3,
        ValueType::Value,
    ));
    let later = base.clone().with_overlay(writes.clone(), local + 4);
    assert_eq!(
        first.get("a")?.and_then(|entry| entry.value).as_deref(),
        Some(b"first".as_slice())
    );
    assert!(first.get("b")?.is_some_and(|entry| entry.value.is_none()));
    assert_eq!(
        later.get("a")?.and_then(|entry| entry.value).as_deref(),
        Some(b"later".as_slice())
    );
    assert_eq!(
        later.get("b")?.and_then(|entry| entry.value).as_deref(),
        Some(b"".as_slice())
    );
    assert_eq!(
        base.get("a")?.and_then(|entry| entry.value).as_deref(),
        Some(b"base".as_slice())
    );
    drop(first);
    drop(later);
    drop(base);
    drop(writes);
    drop(tree);
    let deleted = held.next_back().expect("record")?;
    assert_eq!(deleted.key().as_ref(), b"b");
    assert!(deleted.is_deleted());
    assert_eq!(
        held.next().expect("record")?.into_inner()?.value.as_deref(),
        Some(b"first".as_slice())
    );
    assert!(held.next().is_none());
    Ok(())
}
