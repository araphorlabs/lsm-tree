use crate::{
    checksum::ChecksummedWriter,
    file::{fsync_directory, retry_transient_io, rewrite_atomic, CURRENT_VERSION_FILE},
    version::Version,
};
use byteorder::{LittleEndian, WriteBytesExt};
use std::{
    io::{BufWriter, Write},
    path::Path,
};

pub fn persist_version(folder: &Path, version: &Version) -> crate::Result<()> {
    log::trace!(
        "Persisting version {} in {}",
        version.id(),
        folder.display(),
    );

    let path = folder.join(format!("v{}", version.id()));
    let file = retry_transient_io(|| std::fs::File::create(&path))?;
    let writer = BufWriter::new(&file);
    let mut writer = ChecksummedWriter::new(writer);

    {
        let mut writer = sfa::Writer::from_writer(&mut writer);

        version.encode_into(&mut writer)?;

        writer.finish().map_err(|e| match e {
            sfa::Error::Io(e) => crate::Error::from(e),
            _ => unreachable!(),
        })?;
    }

    writer.flush()?;

    let checksum = writer.checksum();

    drop(writer);

    file.sync_all()?;

    // IMPORTANT: fsync folder on Unix
    fsync_directory(folder)?;

    rewrite_atomic(
        &folder.join(CURRENT_VERSION_FILE),
        &version.current_bytes(checksum)?,
    )?;

    Ok(())
}

impl Version {
    fn current_bytes(&self, checksum: crate::checksum::Checksum) -> std::io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        bytes.write_u64::<LittleEndian>(self.id())?;
        bytes.write_u128::<LittleEndian>(checksum.into_u128())?;
        bytes.write_u8(0)?;
        Ok(bytes)
    }

    pub(crate) fn checkpoint(
        &self,
        folder: &Path,
        admit: &mut dyn FnMut(&Path, Option<u64>) -> std::io::Result<()>,
    ) -> crate::Result<()> {
        let mut bytes = std::io::Cursor::new(Vec::new());
        let mut output = ChecksummedWriter::new(&mut bytes);
        {
            let mut writer = sfa::Writer::from_writer(&mut output);
            self.encode_into(&mut writer)?;
            writer.finish().map_err(|error| match error {
                sfa::Error::Io(error) => crate::Error::from(error),
                _ => unreachable!(),
            })?;
        }
        output.flush()?;
        let current = self.current_bytes(output.checksum())?;
        drop(output);
        let bytes = bytes.into_inner();
        let path = folder.join(format!("v{}", self.id()));
        admit(&path, Some(bytes.len() as u64))?;
        admit(
            &folder.join(CURRENT_VERSION_FILE),
            Some(current.len() as u64),
        )?;
        let mut file = std::fs::File::create_new(&path)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fsync_directory(folder)?;
        rewrite_atomic(&folder.join(CURRENT_VERSION_FILE), &current)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TreeType;
    use test_log::test;

    #[test]
    fn checkpoint_metadata_admission() -> crate::Result<()> {
        let ordinary = tempfile::tempdir()?;
        let saved = tempfile::tempdir()?;
        let refused = tempfile::tempdir()?;
        let version = Version::new(0, TreeType::Standard);
        persist_version(ordinary.path(), &version)?;
        version.checkpoint(saved.path(), &mut |path, length| {
            assert!(!path.exists());
            assert!(length.is_some());
            Ok(())
        })?;
        for name in ["v0", CURRENT_VERSION_FILE] {
            assert_eq!(
                std::fs::read(ordinary.path().join(name))?,
                std::fs::read(saved.path().join(name))?
            );
        }
        let result = version.checkpoint(refused.path(), &mut |path, _| {
            if path
                .file_name()
                .is_some_and(|name| name == CURRENT_VERSION_FILE)
            {
                return Err(std::io::Error::other("metadata refused"));
            }
            Ok(())
        });
        assert!(result.is_err());
        assert_eq!(std::fs::read_dir(refused.path())?.count(), 0);
        Ok(())
    }

    #[test]
    fn version_persist_replaces_orphaned_file() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let version = Version::new(0, TreeType::Standard);

        // Simulates the leftover of a persist that failed midway
        std::fs::write(dir.path().join("v0"), b"partial")?;

        persist_version(dir.path(), &version)?;

        assert_ne!(
            b"partial".as_slice(),
            &*std::fs::read(dir.path().join("v0"))?
        );
        assert!(dir.path().join(CURRENT_VERSION_FILE).try_exists()?);

        Ok(())
    }
}
