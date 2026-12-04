// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::fs::{self, File};
use std::io::{self, Read, Seek};
use std::path::Path;
use std::time::Duration;

use lance_index::scalar::InvertedIndexParams;
use lance_index::scalar::inverted::tokenizer::{
    LANCE_LANGUAGE_MODEL_HOME_ENV_KEY, language_model_home,
};
use sha2::{Digest, Sha256};
use tempfile::{NamedTempFile, tempdir_in};

use crate::{Error, Result};

// The largest supported dictionary archive is 50 MiB.
const MAX_DOWNLOAD_BYTES: u64 = 64 * 1024 * 1024;
const LINDERA_FILES: &[&str] = &[
    "dict.da",
    "dict.vals",
    "dict.words",
    "dict.wordsidx",
    "matrix.mtx",
    "char_def.bin",
    "unk.bin",
    "metadata.json",
];

#[derive(Clone, Copy)]
pub(crate) struct Model<'a> {
    name: &'a str,
    url: &'a str,
    digest: &'a str,
}

// Match jieba-rs 0.10.3 and the compiled dictionary format of Lindera 3.0.7.
const JIEBA: Model = Model {
    name: "jieba/default",
    url: "https://raw.githubusercontent.com/messense/jieba-rs/c62e0df1f9dcc2cc1e014711c5aa4561ae260538/jieba/src/data/dict.txt",
    digest: "139519822fe8ab9e10d9d07e68ea0451045380aedaf54ecc51e2a28c6b42a13f",
};
const MODELS: &[Model] = &[
    JIEBA,
    Model {
        name: "lindera/ipadic",
        url: "https://github.com/lindera/lindera/releases/download/v3.0.7/lindera-ipadic-3.0.7.zip",
        digest: "a40ce8820f1ce61d3257bf8ac14f999ae29abe78d4b81b4488594005ae863ee0",
    },
    Model {
        name: "lindera/ko-dic",
        url: "https://github.com/lindera/lindera/releases/download/v3.0.7/lindera-ko-dic-3.0.7.zip",
        digest: "c11bbde53692662b3941a6b8c24c7b81bac90a518c5994e8418b10843249fbf0",
    },
    Model {
        name: "lindera/unidic",
        url: "https://github.com/lindera/lindera/releases/download/v3.0.7/lindera-unidic-3.0.7.zip",
        digest: "dde2e3080799ab69e270107c9ea7ce865456c4099a5545bf92d00ebe5c7c3e00",
    },
];

impl Model<'static> {
    pub(crate) fn for_name(name: &str) -> Option<Self> {
        // An explicit model home is managed by the caller. It may hold a
        // custom dictionary under the same name as one of the defaults.
        if std::env::var_os(LANCE_LANGUAGE_MODEL_HOME_ENV_KEY).is_some() {
            return None;
        }
        let name = if name == "jieba" {
            "jieba/default"
        } else {
            name
        };
        MODELS.iter().find(|model| model.name == name).copied()
    }

    pub(crate) fn for_params(params: &InvertedIndexParams) -> Result<Option<Self>> {
        let details = lance_index::pbold::InvertedIndexDetails::try_from(params)?;
        Ok(details.base_tokenizer.as_deref().and_then(Self::for_name))
    }

    pub(crate) async fn ensure_async(self) -> Result<()> {
        tokio::task::spawn_blocking(move || self.ensure())
            .await
            .map_err(|e| Error::Runtime {
                message: e.to_string(),
            })?
    }

    pub(crate) fn ensure(self) -> Result<()> {
        let (Some(home), Some(cache)) = (language_model_home(), dirs::cache_dir()) else {
            return Ok(());
        };
        self.install(&home, &cache.join("lancedb/language-models"), || {
            let agent = ureq::AgentBuilder::new()
                .timeout_connect(Duration::from_secs(30))
                .timeout_read(Duration::from_secs(60))
                .build();
            let response = agent.get(self.url).call().map_err(io::Error::other)?;
            Ok(response.into_reader())
        }).map_err(|err| Error::Runtime {
            message: format!(
                "Could not install the {} dictionary from {}: {err}. For offline use, install it under {LANCE_LANGUAGE_MODEL_HOME_ENV_KEY}.",
                self.name, self.url
            ),
        })
    }
}

impl Model<'_> {
    fn verified(&self, file: &mut File) -> io::Result<bool> {
        let mut hasher = Sha256::new();
        io::copy(file, &mut hasher)?;
        Ok(format!("{:x}", hasher.finalize()) == self.digest)
    }

    fn install<R: Read>(
        &self,
        home: &Path,
        cache: &Path,
        download: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<()> {
        let destination = home.join(self.name);
        if destination.is_dir() {
            return Ok(());
        }
        fs::create_dir_all(cache)?;
        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(cache.join(format!("{}.lock", self.digest)))?;
        lock.lock()?;
        if destination.is_dir() {
            return Ok(());
        }
        let archive = cache.join(self.digest);
        let verified = match File::open(&archive) {
            Ok(mut file) => self.verified(&mut file)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => return Err(error),
        };
        if !verified {
            let mut staging = NamedTempFile::new_in(cache)?;
            let size = io::copy(&mut download()?.take(MAX_DOWNLOAD_BYTES + 1), &mut staging)?;
            if size > MAX_DOWNLOAD_BYTES {
                return Err(io::Error::other("dictionary download exceeds 64 MiB"));
            }
            staging.rewind()?;
            if !self.verified(staging.as_file_mut())? {
                return Err(io::Error::other("dictionary checksum mismatch"));
            }
            staging.persist(&archive)?;
        }

        let parent = destination.parent().unwrap();
        fs::create_dir_all(parent)?;
        let staging = tempdir_in(parent)?;
        if let Some(kind) = self.name.strip_prefix("lindera/") {
            let main = staging.path().join("main");
            fs::create_dir(&main)?;
            let mut zip = zip::ZipArchive::new(File::open(archive)?)?;
            // Copy only the dictionary components from the pinned distribution.
            for name in LINDERA_FILES {
                let mut member = zip.by_name(&format!("lindera-{kind}/{name}"))?;
                io::copy(&mut member, &mut File::create(main.join(name))?)?;
            }
            let dictionary = destination.join("main");
            let dictionary = dictionary.to_str().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Lindera requires a UTF-8 model path",
                )
            })?;
            let config = serde_json::json!({
                "segmenter": {"mode": "normal", "dictionary": dictionary}
            });
            fs::write(staging.path().join("config.yml"), config.to_string())?;
        } else {
            fs::copy(archive, staging.path().join("dict.txt"))?;
        }
        match fs::rename(staging.path(), &destination) {
            // Another installer can target the same model home with a
            // different cache (and therefore a different lock).
            Err(_) if destination.is_dir() => Ok(()),
            result => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Write};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn first_use_downloads_once_and_reinstalls_offline() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("models");
        let cache = tmp.path().join("cache");
        let bytes = b"\xe4\xb8\xad\xe5\x9b\xbd 100 n\n";
        let digest = format!("{:x}", Sha256::digest(bytes));
        let model = Model {
            digest: &digest,
            ..JIEBA
        };
        let requests = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    model
                        .install(&home, &cache, || {
                            requests.fetch_add(1, Ordering::Relaxed);
                            Ok(Cursor::new(bytes))
                        })
                        .unwrap();
                });
            }
        });
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        let installed = home.join("jieba/default");
        assert_eq!(fs::read(installed.join("dict.txt")).unwrap(), bytes);
        fs::remove_dir_all(&installed).unwrap();
        model
            .install(&home, &cache, || -> io::Result<io::Empty> {
                panic!("a cached dictionary must work offline")
            })
            .unwrap();
        assert_eq!(fs::read(installed.join("dict.txt")).unwrap(), bytes);
    }

    #[test]
    fn incomplete_download_can_be_retried() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("models");
        let cache = tmp.path().join("cache");
        let bytes = b"word 100 n\n";
        let digest = format!("{:x}", Sha256::digest(bytes));
        let model = Model {
            digest: &digest,
            ..JIEBA
        };
        let error = model
            .install(&home, &cache, || Ok(Cursor::new(b"short")))
            .unwrap_err();
        assert!(error.to_string().contains("checksum"));
        assert!(!home.join(model.name).exists());
        // Ignore a damaged cache entry left by an external writer.
        fs::write(cache.join(&digest), b"bad cache entry").unwrap();
        model
            .install(&home, &cache, || Ok(Cursor::new(bytes)))
            .unwrap();
        assert_eq!(fs::read(cache.join(&digest)).unwrap(), bytes);
    }

    #[test]
    fn existing_models_take_precedence() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("models");
        let cache = tmp.path().join("cache");
        let destination = home.join(JIEBA.name);
        fs::create_dir_all(&destination).unwrap();
        fs::write(destination.join("dict.txt"), "custom 123 n\n").unwrap();
        JIEBA
            .install(&home, &cache, || -> io::Result<io::Empty> {
                panic!("an installed dictionary must work offline")
            })
            .unwrap();
        assert!(!cache.exists());
        assert_eq!(
            fs::read_to_string(destination.join("dict.txt")).unwrap(),
            "custom 123 n\n"
        );
    }

    #[test]
    fn model_installed_during_download_is_preserved() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("models");
        let destination = home.join(JIEBA.name);
        let bytes = b"default 123 n\n";
        let digest = format!("{:x}", Sha256::digest(bytes));
        let model = Model {
            digest: &digest,
            ..JIEBA
        };
        model
            .install(&home, &tmp.path().join("cache"), || {
                fs::create_dir_all(&destination)?;
                fs::write(destination.join("dict.txt"), b"custom 456 n\n")?;
                Ok(Cursor::new(bytes))
            })
            .unwrap();
        assert_eq!(
            fs::read(destination.join("dict.txt")).unwrap(),
            b"custom 456 n\n"
        );
    }

    #[test]
    fn lindera_installs_compiled_files_and_configures_final_path() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("models");
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for &name in LINDERA_FILES {
            zip.start_file(
                format!("lindera-ipadic/{name}"),
                zip::write::SimpleFileOptions::default(),
            )
            .unwrap();
            zip.write_all(name.as_bytes()).unwrap();
        }
        let bytes = zip.finish().unwrap().into_inner();
        let digest = format!("{:x}", Sha256::digest(&bytes));
        let model = Model {
            name: "lindera/ipadic",
            digest: &digest,
            url: "",
        };
        model
            .install(&home, &tmp.path().join("cache"), || Ok(bytes.as_slice()))
            .unwrap();
        let destination = home.join(model.name);
        let config: serde_json::Value =
            serde_json::from_reader(File::open(destination.join("config.yml")).unwrap()).unwrap();
        let dictionary = Path::new(config["segmenter"]["dictionary"].as_str().unwrap());
        assert_eq!(dictionary, destination.join("main"));
        assert_eq!(
            fs::read(dictionary.join("dict.words")).unwrap(),
            b"dict.words"
        );
    }
}
