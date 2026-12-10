//! Publication destinations. Every put makes a complete object visible atomically.

use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use url::Url;

const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;

pub(crate) trait Storage: Send {
    fn manifest(&self, key: &str) -> Result<Option<Vec<u8>>>;
    fn put(&self, key: &str, source: &Path) -> Result<()>;

    /// Read the stored object and compare its length and SHA-256 before retiring staged data.
    /// A missing or mismatched object returns false. Storage errors propagate to the caller.
    fn verify(&self, key: &str, bytes: u64, sha256: &str) -> Result<bool>;
}

pub(crate) fn open(destination: &str) -> Result<Box<dyn Storage>> {
    if !destination.contains("://") {
        ensure!(!destination.is_empty(), "output directory cannot be empty");
        return Ok(Box::new(Directory(destination.into())));
    }
    let url = Url::parse(destination).context("invalid output URI")?;
    ensure!(
        url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "use environment variables for credentials and a plain destination URI"
    );
    match url.scheme() {
        "file" => Ok(Box::new(Directory(
            url.to_file_path()
                .map_err(|_| anyhow::anyhow!("invalid file URI"))?,
        ))),
        #[cfg(feature = "cloud")]
        "s3" | "gs" | "az" => Ok(Box::new(cloud::Cloud::open(&url)?)),
        #[cfg(not(feature = "cloud"))]
        "s3" | "gs" | "az" => bail!("rebuild with --features cloud for object storage"),
        scheme => bail!(
            "unsupported output scheme {scheme:?} (use a directory, file://, s3://, gs:// or az://)"
        ),
    }
}

struct Directory(PathBuf);

impl Directory {
    fn read(&self, key: &str) -> Result<Option<File>> {
        let path = self.0.join(key);
        match File::open(&path) {
            Ok(file) => Ok(Some(file)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err).with_context(|| format!("reading {}", path.display())),
        }
    }
}

impl Storage for Directory {
    fn manifest(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let Some(file) = self.read(key)? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        file.take(MAX_MANIFEST_BYTES + 1).read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() as u64 <= MAX_MANIFEST_BYTES,
            "oversized manifest"
        );
        Ok(Some(bytes))
    }

    fn put(&self, key: &str, source: &Path) -> Result<()> {
        let path = self.0.join(key);
        let parent = path.parent().context("missing output directory")?;
        fs::create_dir_all(parent)?;
        let mut temp = NamedTempFile::new_in(parent)?;
        io::copy(&mut File::open(source)?, &mut temp)?;
        temp.as_file().sync_all()?;
        temp.persist(&path)?;
        #[cfg(unix)]
        File::open(parent)?.sync_all()?;
        Ok(())
    }

    fn verify(&self, key: &str, bytes: u64, sha256: &str) -> Result<bool> {
        let Some(file) = self.read(key)? else {
            return Ok(false);
        };
        if file.metadata()?.len() != bytes {
            return Ok(false);
        }
        let mut hash = Sha256::new();
        let count = io::copy(&mut file.take(bytes.saturating_add(1)), &mut hash)?;
        Ok(count == bytes && hex::encode(hash.finalize()) == sha256)
    }
}

#[cfg(feature = "cloud")]
mod cloud {
    use std::env;
    use std::path::Path;
    use std::sync::Arc;

    use anyhow::{Context, Result, ensure};
    use futures_util::TryStreamExt;
    use object_store::buffered::BufWriter;
    use object_store::path::Path as ObjectPath;
    use object_store::{Attribute, Attributes, Error, ObjectStore, ObjectStoreExt, parse_url_opts};
    use sha2::{Digest, Sha256};
    use tokio::io::AsyncWriteExt;
    use tokio::runtime::{Builder, Runtime};
    use url::Url;

    use super::{MAX_MANIFEST_BYTES, Storage};

    pub(super) struct Cloud {
        store: Arc<dyn ObjectStore>,
        prefix: ObjectPath,
        runtime: Runtime,
    }

    impl Cloud {
        pub fn open(url: &Url) -> Result<Self> {
            let vars = env::vars_os().filter_map(|(key, value)| {
                let key = key.into_string().ok()?;
                if !["AWS_", "AZURE_", "GOOGLE_"]
                    .iter()
                    .any(|prefix| key.starts_with(prefix))
                {
                    return None;
                }
                Some((key, value.into_string().ok()?))
            });
            let (store, prefix) = parse_url_opts(url, vars).context("configuring object store")?;
            Ok(Self {
                store: Arc::from(store),
                prefix,
                runtime: Builder::new_current_thread().enable_all().build()?,
            })
        }

        fn path(&self, key: &str) -> ObjectPath {
            key.split('/')
                .fold(self.prefix.clone(), |path, part| path.join(part))
        }
    }

    impl Storage for Cloud {
        fn manifest(&self, key: &str) -> Result<Option<Vec<u8>>> {
            self.runtime.block_on(async {
                match self.store.get(&self.path(key)).await {
                    Ok(result) => {
                        ensure!(result.meta.size <= MAX_MANIFEST_BYTES, "oversized manifest");
                        let mut bytes = Vec::with_capacity(result.meta.size as usize);
                        let mut stream = result.into_stream();
                        while let Some(chunk) = stream.try_next().await? {
                            ensure!(
                                chunk.len() <= MAX_MANIFEST_BYTES as usize - bytes.len(),
                                "oversized manifest"
                            );
                            bytes.extend_from_slice(&chunk);
                        }
                        Ok(Some(bytes))
                    }
                    Err(Error::NotFound { .. }) => Ok(None),
                    Err(err) => Err(err).context("reading published manifest"),
                }
            })
        }

        fn put(&self, key: &str, source: &Path) -> Result<()> {
            self.runtime.block_on(async {
                let (content_type, cache) = if key.ends_with(".parquet") {
                    (
                        "application/vnd.apache.parquet",
                        "public, max-age=31536000, immutable",
                    )
                } else {
                    ("application/json", "no-cache")
                };
                let attrs = Attributes::from_iter([
                    (Attribute::ContentType, content_type),
                    (Attribute::CacheControl, cache),
                ]);
                let mut file = tokio::fs::File::open(source).await?;
                let mut writer = BufWriter::new(self.store.clone(), self.path(key))
                    .with_max_concurrency(1)
                    .with_attributes(attrs);
                if let Err(err) = tokio::io::copy(&mut file, &mut writer).await {
                    writer.abort().await.context("aborting incomplete upload")?;
                    return Err(err.into());
                }
                writer.shutdown().await?;
                Ok(())
            })
        }

        fn verify(&self, key: &str, bytes: u64, sha256: &str) -> Result<bool> {
            self.runtime.block_on(async {
                let object = match self.store.get(&self.path(key)).await {
                    Ok(result) => result,
                    Err(Error::NotFound { .. }) => return Ok(false),
                    Err(err) => return Err(err).context("reading archived Parquet"),
                };
                if object.meta.size != bytes {
                    return Ok(false);
                }
                let mut stream = object.into_stream();
                let mut remaining = bytes;
                let mut hash = Sha256::new();
                while let Some(chunk) = stream
                    .try_next()
                    .await
                    .context("verifying archived Parquet")?
                {
                    let Some(rest) = remaining.checked_sub(chunk.len() as u64) else {
                        return Ok(false);
                    };
                    hash.update(&chunk);
                    remaining = rest;
                }
                Ok(remaining == 0 && hex::encode(hash.finalize()) == sha256)
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check_stored_bytes(storage: &dyn Storage) -> Result<()> {
        let input = NamedTempFile::new()?;
        let key = "daily/archive.parquet";
        let original = b"reference bytes";
        let digest = hex::encode(Sha256::digest(original));
        let bytes = original.len() as u64;
        assert!(!storage.verify(key, bytes, &digest)?);
        fs::write(input.path(), original)?;
        storage.put(key, input.path())?;
        assert!(storage.verify(key, bytes, &digest)?);
        assert!(!storage.verify(key, bytes + 1, &digest)?);
        fs::write(input.path(), b"incorrect bytes")?;
        storage.put(key, input.path())?;
        assert!(!storage.verify(key, bytes, &digest)?);
        Ok(())
    }

    #[test]
    fn directory_verification_checks_size_and_stored_content() -> Result<()> {
        let dir = tempfile::tempdir()?;
        check_stored_bytes(&Directory(dir.path().to_owned()))
    }

    #[cfg(feature = "cloud")]
    #[test]
    fn object_verification_checks_size_and_streamed_content() -> Result<()> {
        check_stored_bytes(&cloud::Cloud::open(&Url::parse("memory:///")?)?)
    }
}
