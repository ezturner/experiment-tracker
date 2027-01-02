//! Segments in S3, Google Cloud Storage, Azure Blob Storage, or any compatible object store.

use crate::engine::io::SegmentIo;
use bytes::Bytes;
use futures::{FutureExt, StreamExt, TryStreamExt};
use moka::future::Cache;
use object_store::{
    ClientOptions, ObjectStore, ObjectStoreExt, PutPayload, RetryConfig, WriteMultipart,
    aws::{AmazonS3, AmazonS3Builder},
    client::{HttpClient, HttpConnector},
    path::Path as Key,
    signer::Signer,
};
#[cfg(feature = "cloud-storage")]
use object_store::{azure::MicrosoftAzureBuilder, gcp::GoogleCloudStorageBuilder};
use std::{
    fs::File,
    future::Future,
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
        mpsc,
    },
    time::Duration,
};
use tokio::{io::AsyncReadExt, runtime::Runtime};
use trk_core::{Error, Result};

/// Ranges closer than this are fetched together. A round trip costs more than on a local disk, so
/// the gap is larger than there.
const GAP: u64 = 256 << 10;
/// Reads go through a cache of blocks of this size. A query over thousands of short series asks for
/// as many small ranges next to each other, and a request each would take longer than the query.
const BLOCK: u64 = 256 << 10;
/// Reads of more than this at once, such as a merge, neither need the cache nor should flush it.
const BULK: u64 = 8 << 20;
/// Blocks one read waits for at the same time.
const READS: usize = 32;
/// Larger files go up in parts of this size.
const PART: u64 = 8 << 20;
/// Groups missing block indices into contiguous runs (allowing a 1-block gap == `GAP`), capped at
/// `BULK / BLOCK` blocks per GET so cold multi-block reads coalesce into a single S3 request.
fn missing_block_runs(numbers: &[u64], cached: &[bool]) -> Vec<Vec<(usize, u64)>> {
    let max_run = (BULK / BLOCK).max(1);
    let mut runs: Vec<Vec<(usize, u64)>> = vec![];
    for (idx, (&n, &hit)) in numbers.iter().zip(cached).enumerate() {
        if hit {
            continue;
        }
        match runs.last_mut() {
            Some(run) if n <= run.last().unwrap().1 + 2 && n - run[0].1 < max_run => {
                run.push((idx, n));
            }
            _ => runs.push(vec![(idx, n)]),
        }
    }
    runs
}

/// The part of consecutive blocks from `first` on that holds `r`, or `None` if they end before it.
fn cut(blocks: &[Bytes], first: u64, r: &Range<u64>) -> Option<Bytes> {
    let from = (r.start - first * BLOCK) as usize;
    let len = (r.end - r.start) as usize;
    match blocks {
        [one] => (from + len <= one.len()).then(|| one.slice(from..from + len)),
        _ => {
            let all: Vec<u8> = blocks.iter().flat_map(|b| b.iter().copied()).skip(from).take(len).collect();
            (all.len() == len).then(|| all.into())
        }
    }
}

/// Parts of one file on their way at the same time.
const PARALLEL: usize = 6;
/// Objects per request to delete them, and such requests at a time. The protocol allows 1,000, but a
/// server that needs a few milliseconds for each would not answer before the request times out.
const DELETE_KEYS: usize = 100;
const DELETES: usize = 8;

/// Where the bucket is. The defaults are those of the `cluster` profile in `docker-compose.yml`.
#[derive(Clone, PartialEq, Eq)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "trk".into(),
            region: "us-east-1".into(),
            access_key: "trkstore".into(),
            secret_key: "trk-local-only".into(),
        }
    }
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "S3Config({}/{}, {})", self.endpoint, self.bucket, self.region)
    }
}

/// `object_store` connector that uses our explicit `ring` + platform-verifier `reqwest::Client`
/// instead of calling `CryptoProvider::install_default()` globally.
#[derive(Debug)]
struct ExplicitTlsConnector {
    endpoint: String,
}

impl HttpConnector for ExplicitTlsConnector {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        let client =
            trk_core::http::build_client(&self.endpoint, Duration::from_secs(5), Some(Duration::from_secs(30)))
                .map_err(|e| object_store::Error::Generic { store: "S3", source: e.into() })?;
        Ok(HttpClient::new(client))
    }
}

impl S3Config {
    /// The defaults, overridden by `TRK_S3_ENDPOINT`, `_BUCKET`, `_REGION`, `_ACCESS_KEY`, `_SECRET_KEY`.
    pub fn from_env() -> Self {
        let base = Self::default();
        let or = |name: &str, default: String| std::env::var(name).ok().filter(|v| !v.is_empty()).unwrap_or(default);
        Self {
            endpoint: or("TRK_S3_ENDPOINT", base.endpoint),
            bucket: or("TRK_S3_BUCKET", base.bucket),
            region: or("TRK_S3_REGION", base.region),
            access_key: or("TRK_S3_ACCESS_KEY", base.access_key),
            secret_key: or("TRK_S3_SECRET_KEY", base.secret_key),
        }
    }

    fn client(&self) -> Result<AmazonS3> {
        let plain = self.endpoint.starts_with("http://");
        let retry = RetryConfig { max_retries: 5, retry_timeout: Duration::from_secs(30), ..RetryConfig::default() };
        AmazonS3Builder::new()
            .with_endpoint(self.endpoint.trim_end_matches('/'))
            .with_bucket_name(&self.bucket)
            .with_region(&self.region)
            .with_access_key_id(&self.access_key)
            .with_secret_access_key(&self.secret_key)
            .with_retry(retry)
            .with_http_connector(ExplicitTlsConnector { endpoint: self.endpoint.clone() })
            .with_client_options(
                ClientOptions::new().with_allow_http(plain).with_connect_timeout(Duration::from_secs(5)),
            )
            .build()
            .map_err(|e| Error::Invalid(format!("S3 settings: {e}")))
    }
}

/// Google Cloud Storage bucket configuration.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct GcsConfig {
    pub bucket: String,
    pub service_account: Option<String>,
    pub endpoint: Option<String>,
}

impl std::fmt::Debug for GcsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GcsConfig(gs://{})", self.bucket)
    }
}

impl GcsConfig {
    pub fn from_env() -> Self {
        let get = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        Self {
            bucket: get("TRK_GCS_BUCKET").unwrap_or_default(),
            service_account: get("TRK_GCS_SERVICE_ACCOUNT").or_else(|| get("GOOGLE_APPLICATION_CREDENTIALS")),
            endpoint: get("TRK_GCS_ENDPOINT"),
        }
    }

    #[cfg(feature = "cloud-storage")]
    fn client(&self) -> Result<Arc<dyn ObjectStore>> {
        if self.bucket.is_empty() {
            return Err(Error::Invalid("GCS bucket name (TRK_GCS_BUCKET) is required".into()));
        }
        let gcs_endpoint = self.endpoint.clone().unwrap_or_else(|| "https://storage.googleapis.com".into());
        let retry = RetryConfig { max_retries: 5, retry_timeout: Duration::from_secs(30), ..RetryConfig::default() };
        let mut b = GoogleCloudStorageBuilder::from_env()
            .with_bucket_name(&self.bucket)
            .with_retry(retry)
            .with_http_connector(ExplicitTlsConnector { endpoint: gcs_endpoint });
        if let Some(sa) = &self.service_account {
            b = b.with_service_account_path(sa);
        }
        if let Some(ep) = &self.endpoint {
            let plain = ep.starts_with("http://");
            b = b.with_url(ep).with_client_options(
                ClientOptions::new().with_allow_http(plain).with_connect_timeout(Duration::from_secs(5)),
            );
        }
        let store = b.build().map_err(|e| Error::Invalid(format!("GCS settings: {e}")))?;
        Ok(Arc::new(store))
    }
}

/// Azure Blob Storage container configuration.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct AzureConfig {
    pub account: String,
    pub container: String,
    pub access_key: Option<String>,
    pub endpoint: Option<String>,
}

impl std::fmt::Debug for AzureConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AzureConfig({}/{})", self.account, self.container)
    }
}

impl AzureConfig {
    pub fn from_env() -> Self {
        let get = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        Self {
            account: get("TRK_AZURE_ACCOUNT").or_else(|| get("AZURE_STORAGE_ACCOUNT_NAME")).unwrap_or_default(),
            container: get("TRK_AZURE_CONTAINER").unwrap_or_default(),
            access_key: get("TRK_AZURE_ACCESS_KEY").or_else(|| get("AZURE_STORAGE_ACCOUNT_KEY")),
            endpoint: get("TRK_AZURE_ENDPOINT"),
        }
    }

    #[cfg(feature = "cloud-storage")]
    fn client(&self) -> Result<Arc<dyn ObjectStore>> {
        if self.container.is_empty() {
            return Err(Error::Invalid("Azure container name (TRK_AZURE_CONTAINER) is required".into()));
        }
        let azure_endpoint =
            self.endpoint.clone().unwrap_or_else(|| format!("https://{}.blob.core.windows.net", self.account));
        let retry = RetryConfig { max_retries: 5, retry_timeout: Duration::from_secs(30), ..RetryConfig::default() };
        let mut b = MicrosoftAzureBuilder::from_env()
            .with_container_name(&self.container)
            .with_retry(retry)
            .with_http_connector(ExplicitTlsConnector { endpoint: azure_endpoint });
        if !self.account.is_empty() {
            b = b.with_account(&self.account);
        }
        if let Some(key) = &self.access_key {
            b = b.with_access_key(key);
        }
        if let Some(ep) = &self.endpoint {
            let plain = ep.starts_with("http://");
            b = b.with_endpoint(ep.clone()).with_client_options(
                ClientOptions::new().with_allow_http(plain).with_connect_timeout(Duration::from_secs(5)),
            );
        }
        let store = b.build().map_err(|e| Error::Invalid(format!("Azure settings: {e}")))?;
        Ok(Arc::new(store))
    }
}

fn s3_err(what: &'static str) -> impl Fn(object_store::Error) -> Error {
    crate::io_err(what)
}

/// The bucket, and what was read from it so far.
#[derive(Clone)]
struct Bucket {
    store: Arc<dyn ObjectStore>,
    requests: Arc<AtomicU64>,
    bytes: Arc<AtomicU64>,
}

impl Bucket {
    /// Fetches ranges as they are, coalescing neighbours. What lies past the end comes back short.
    async fn read(&self, key: &Key, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let one = |r: Range<u64>| {
            self.requests.fetch_add(1, Relaxed);
            async move {
                let got = self.store.get_range(key, r).await?;
                self.bytes.fetch_add(got.len() as u64, Relaxed);
                Ok(got)
            }
        };
        object_store::coalesce_ranges(ranges, one, GAP).await.map_err(s3_err("read segment"))
    }
}

/// Segments below one prefix of a bucket.
pub struct ObjectIo {
    bucket: Bucket,
    /// Identity of the cluster, so that several can share a bucket.
    prefix: String,
    /// Callers are threads that compute, and wait here for the network. `None` only while dropping.
    runtime: Option<Runtime>,
    scratch: Scratch,
    /// `(path, block number)`. Objects never change, so a block is good for as long as it is here.
    blocks: Cache<(Arc<str>, u64), Bytes>,
    cache_enabled: bool,
}

impl Drop for ObjectIo {
    fn drop(&mut self) {
        // Waiting for a runtime to end is not allowed inside another one.
        if let Some(r) = self.runtime.take() {
            r.shutdown_background();
        }
    }
}

impl ObjectIo {
    /// Connects to the bucket; `new` allows creating one. `scratch` holds files until they are
    /// uploaded, `cache` is the memory for blocks read.
    pub fn open(cfg: &S3Config, prefix: &str, scratch: &Path, cache: u64, new: bool) -> Result<Self> {
        let s3 = Arc::new(cfg.client()?);
        let io = Self::from_store(s3.clone(), prefix, scratch, cache)?;
        let (endpoint, bucket) = (cfg.endpoint.clone(), cfg.bucket.clone());
        io.wait(async move {
            let first = s3.list(Some(&Key::from("trk-probe"))).next().await;
            let Some(Err(e)) = first else { return Ok(()) };
            let made = if new {
                // Whatever the reason, creating the bucket gives the clearest answer.
                tracing::debug!("listing bucket '{bucket}': {e}");
                create(&s3, &endpoint, &bucket).await
            } else {
                Err(e.to_string())
            };
            made.map_err(|why| {
                tracing::error!("S3 at {endpoint}: {why}");
                Error::Unavailable(format!(
                    "cannot use bucket '{bucket}' at {endpoint}; start one with `docker compose --profile cluster up \
                     -d`, or set TRK_S3_ENDPOINT, TRK_S3_ACCESS_KEY and TRK_S3_SECRET_KEY"
                ))
            })
        })?;
        Ok(io)
    }

    #[cfg(feature = "cloud-storage")]
    pub fn open_gcs(cfg: &GcsConfig, prefix: &str, scratch: &Path, cache: u64) -> Result<Self> {
        let store = cfg.client()?;
        Self::from_store(store, prefix, scratch, cache)
    }

    #[cfg(feature = "cloud-storage")]
    pub fn open_azure(cfg: &AzureConfig, prefix: &str, scratch: &Path, cache: u64) -> Result<Self> {
        let store = cfg.client()?;
        Self::from_store(store, prefix, scratch, cache)
    }

    fn from_store(store: Arc<dyn ObjectStore>, prefix: &str, scratch: &Path, cache: u64) -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("trk-obj")
            .enable_all()
            .build()
            .map_err(crate::io_err("start the object-store threads"))?;
        Ok(Self {
            bucket: Bucket { store, requests: Arc::default(), bytes: Arc::default() },
            prefix: prefix.into(),
            runtime: Some(runtime),
            scratch: Scratch::new(scratch)?,
            blocks: Cache::builder().max_capacity(cache).weigher(|_, b: &Bytes| b.len() as u32 + 64).build(),
            cache_enabled: cache > 0,
        })
    }

    fn store(&self) -> Arc<dyn ObjectStore> {
        self.bucket.store.clone()
    }

    fn key(&self, path: &str) -> Key {
        Key::from(format!("{}/{path}", self.prefix))
    }

    /// Runs a request on the S3 threads. Works from any thread, a runtime's own included.
    ///
    /// The caller just sleeps. It may hold a lock, such as that of a segment being opened, so it must
    /// not wait inside rayon: there it would take up other work, which may want the same lock.
    fn wait<T: Send + 'static>(&self, work: impl Future<Output = Result<T>> + Send + 'static) -> Result<T> {
        let gone = || Error::Unavailable("the S3 client stopped".into());
        let (tx, rx) = mpsc::sync_channel(1);
        self.runtime.as_ref().ok_or_else(gone)?.spawn(async move {
            let _ = tx.send(work.await);
        });
        rx.recv().map_err(|_| gone())?
    }

    /// Blocks of one object, from memory if they are there. Adjacent missing blocks are fetched in
    /// one coalesced range request rather than one GET per 256 KiB block.
    fn blocks(&self, path: &str, numbers: &[u64]) -> Result<Vec<Bytes>> {
        let path: Arc<str> = path.into();
        let mut out: Vec<Option<Bytes>> = if self.cache_enabled {
            numbers.iter().map(|n| self.blocks.get(&(path.clone(), *n)).now_or_never().flatten()).collect()
        } else {
            vec![None; numbers.len()]
        };
        if out.iter().all(Option::is_some) {
            return Ok(out.into_iter().flatten().collect());
        }
        let cached: Vec<bool> = out.iter().map(Option::is_some).collect();
        let runs = missing_block_runs(numbers, &cached);
        let (bucket, cache, cache_enabled, key) =
            (self.bucket.clone(), self.blocks.clone(), self.cache_enabled, self.key(&path));
        let fetched: Vec<Vec<(usize, Bytes)>> = self.wait(async move {
            let fetch_run = |run: Vec<(usize, u64)>| {
                let (bucket, cache, key, path) = (&bucket, &cache, &key, path.clone());
                async move {
                    if let [(idx, n)] = run.as_slice() {
                        let n = *n;
                        let fetch = async { Ok(bucket.read(key, &[n * BLOCK..(n + 1) * BLOCK]).await?.remove(0)) };
                        let data = if cache_enabled {
                            cache.try_get_with((path, n), fetch).await.map_err(|e: Arc<Error>| (*e).clone())?
                        } else {
                            fetch.await?
                        };
                        return Ok(vec![(*idx, data)]);
                    }
                    let first = run[0].1;
                    let last = run.last().unwrap().1;
                    let span = first * BLOCK..(last + 1) * BLOCK;
                    let blob = bucket.read(key, &[span]).await?.remove(0);
                    let mut filled = Vec::with_capacity(run.len());
                    for (idx, n) in run {
                        let start = ((n - first) * BLOCK) as usize;
                        let end = (start + BLOCK as usize).min(blob.len());
                        let chunk = if start < blob.len() {
                            if cache_enabled {
                                // Own an exact-sized allocation so a cached 256 KiB block never
                                // pins the full coalesced multi-MiB response buffer in memory.
                                Bytes::copy_from_slice(&blob[start..end])
                            } else {
                                blob.slice(start..end)
                            }
                        } else {
                            Bytes::new()
                        };
                        let cacheable = chunk.len() == BLOCK as usize || (n == last && !chunk.is_empty());
                        if cache_enabled && cacheable {
                            cache.insert((path.clone(), n), chunk.clone()).await;
                        }
                        filled.push((idx, chunk));
                    }
                    Ok(filled)
                }
            };
            futures::stream::iter(runs).map(fetch_run).buffered(READS).try_collect().await
        })?;
        for batch in fetched {
            for (idx, data) in batch {
                out[idx] = Some(data);
            }
        }
        Ok(out.into_iter().flatten().collect())
    }

    /// Drops the blocks of objects that have changed or are gone.
    fn forget<'a>(&self, paths: impl IntoIterator<Item = &'a str>) -> Result<()> {
        if !self.cache_enabled {
            return Ok(());
        }
        let gone: std::collections::HashSet<&str> = paths.into_iter().collect();
        let keys: Vec<_> = self.blocks.iter().map(|(k, _)| (*k).clone()).filter(|k| gone.contains(&*k.0)).collect();
        if keys.is_empty() {
            return Ok(());
        }
        let cache = self.blocks.clone();
        self.wait(async move {
            for k in &keys {
                cache.invalidate(k).await;
            }
            Ok(())
        })
    }

    pub fn exists(&self, path: &str) -> Result<bool> {
        let (store, key) = (self.store(), self.key(path));
        self.wait(async move {
            match store.head(&key).await {
                Ok(_) => Ok(true),
                Err(object_store::Error::NotFound { .. }) => Ok(false),
                Err(e) => Err(s3_err("look for an object")(e)),
            }
        })
    }
}

/// `CreateBucket`, which `object_store` leaves out.
async fn create(store: &AmazonS3, endpoint: &str, bucket: &str) -> Result<(), String> {
    let url = store
        .signed_url(reqwest::Method::PUT, &Key::default(), Duration::from_secs(60))
        .await
        .map_err(|e| e.to_string())?;
    let client = trk_core::http::build_client(endpoint, Duration::from_secs(5), Some(Duration::from_secs(10)))?;
    // Without the URL: its query holds a signature.
    let reply = client.put(url).send().await.map_err(|e| format!("{:?}", e.without_url()))?;
    let status = reply.status();
    let body = reply.text().await.unwrap_or_default();
    if status.is_success() {
        tracing::info!("created bucket '{bucket}'");
        return Ok(());
    }
    // Another node was faster.
    if status.as_u16() == 409 && body.contains("BucketAlreadyOwnedByYou") {
        return Ok(());
    }
    Err(format!("{status}: {}", body.chars().take(300).collect::<String>()))
}

impl SegmentIo for ObjectIo {
    fn get_ranges(&self, path: &str, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let short = || Error::Unavailable("storage failed to read segment: it is too short".into());
        let wanted: Vec<Range<u64>> = ranges.iter().filter(|r| !r.is_empty()).cloned().collect();
        let mut got = if wanted.iter().map(|r| r.end - r.start).sum::<u64>() > BULK {
            let (bucket, key) = (self.bucket.clone(), self.key(path));
            self.wait(async move { bucket.read(&key, &wanted).await })?
        } else {
            let span = |r: &Range<u64>| r.start / BLOCK..=(r.end - 1) / BLOCK;
            let mut numbers: Vec<u64> = wanted.iter().flat_map(span).collect();
            numbers.sort_unstable();
            numbers.dedup();
            let blocks: Vec<Bytes> = self.blocks(path, &numbers)?;
            let of = |r: &Range<u64>| {
                let (first, last) = span(r).into_inner();
                let at = numbers.partition_point(|n| *n < first);
                cut(&blocks[at..=at + (last - first) as usize], first, r)
            };
            wanted.iter().map(|r| of(r).ok_or_else(short)).collect::<Result<_>>()?
        }
        .into_iter();
        ranges
            .iter()
            .map(|r| {
                if r.is_empty() {
                    return Ok(Bytes::new());
                }
                got.next().filter(|b| b.len() as u64 == r.end - r.start).ok_or_else(short)
            })
            .collect()
    }

    fn size(&self, path: &str) -> Result<u64> {
        let (store, key) = (self.store(), self.key(path));
        self.wait(async move { store.head(&key).await.map(|m| m.size).map_err(s3_err("find segment")) })
    }

    fn exists(&self, path: &str) -> Result<bool> {
        ObjectIo::exists(self, path)
    }

    fn staging(&self, path: &str) -> Result<PathBuf> {
        static SERIAL: AtomicU64 = AtomicU64::new(0);
        let id = SERIAL.fetch_add(1, Relaxed);
        Ok(self.scratch.dir.join(format!("{}.{id:x}.tmp", path.replace('/', "_"))))
    }

    fn publish(&self, staged: &Path, path: &str) -> Result<()> {
        let (store, key, from) = (self.store(), self.key(path), staged.to_owned());
        let done = self.wait(async move {
            let read = crate::io_err("read a staged file");
            let mut file = tokio::fs::File::open(&from).await.map_err(&read)?;
            let size = file.metadata().await.map_err(&read)?.len();
            if size <= PART {
                let mut data = Vec::with_capacity(size as usize);
                file.read_to_end(&mut data).await.map_err(&read)?;
                return store.put(&key, data.into()).await.map(drop).map_err(s3_err("upload segment"));
            }
            let part_size = PART.max(size.div_ceil(9_000));
            let upload = store.put_multipart(&key).await.map_err(s3_err("upload segment"))?;
            let mut upload = WriteMultipart::new_with_chunk_size(upload, part_size as usize);
            let mut left = size;
            while left > 0 {
                let mut part = vec![0; left.min(part_size) as usize];
                let sent = match file.read_exact(&mut part).await {
                    Err(e) => Err(read(e)),
                    Ok(_) => upload.wait_for_capacity(PARALLEL).await.map_err(s3_err("upload segment")),
                };
                if let Err(e) = sent {
                    let _ = upload.abort().await;
                    return Err(e);
                }
                left -= part.len() as u64;
                upload.put(part.into());
            }
            upload.finish().await.map(drop).map_err(s3_err("upload segment"))
        });
        let _ = std::fs::remove_file(staged);
        done
    }

    fn put(&self, path: &str, data: &[u8]) -> Result<()> {
        let (store, key, data) = (self.store(), self.key(path), PutPayload::from(data.to_vec()));
        self.wait(async move { store.put(&key, data).await.map(drop).map_err(s3_err("upload segment")) })?;
        // Segments never change, but uploaded files may.
        self.forget([path])
    }

    /// S3 acknowledges an object only once it is durable.
    fn sync(&self, _: &[&str]) -> Result<()> {
        Ok(())
    }

    fn remove(&self, paths: &[String]) -> Result<()> {
        if paths.is_empty() {
            return Ok(());
        }
        let keys: Vec<Key> = paths.iter().map(|p| self.key(p)).collect();
        let store = self.store();
        let done = self.wait(async move {
            let some = |keys: &[Key]| {
                let keys: Vec<object_store::Result<Key>> = keys.iter().cloned().map(Ok).collect();
                let mut gone = store.delete_stream(futures::stream::iter(keys).boxed());
                async move {
                    while let Some(done) = gone.next().await {
                        match done {
                            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                            Err(e) => return Err(s3_err("delete segment")(e)),
                        }
                    }
                    Ok(())
                }
            };
            let requests: Vec<_> = keys.chunks(DELETE_KEYS).map(some).collect();
            futures::stream::iter(requests).buffer_unordered(DELETES).try_collect::<()>().await
        });
        self.forget(paths.iter().map(String::as_str))?;
        done
    }

    fn list(&self, prefix: &str) -> Result<Vec<(String, u64, i64)>> {
        let (store, root, at) = (self.store(), format!("{}/", self.prefix), self.key(prefix));
        self.wait(async move {
            let all: Vec<_> = store.list(Some(&at)).try_collect().await.map_err(s3_err("list segments"))?;
            let item = |m: object_store::ObjectMeta| {
                let path = m.location.as_ref().strip_prefix(&root)?.to_owned();
                Some((path, m.size, m.last_modified.timestamp_millis()))
            };
            Ok(all.into_iter().filter_map(item).collect())
        })
    }

    fn counters(&self) -> (u64, u64) {
        (self.bucket.requests.load(Relaxed), self.bucket.bytes.load(Relaxed))
    }
}

/// A directory of this process alone. Whoever starts later clears away what crashed ones left.
struct Scratch {
    dir: PathBuf,
    lock: Option<File>,
}

fn lock(file: &File) -> bool {
    file.try_lock().is_ok()
}

impl Scratch {
    fn new(root: &Path) -> Result<Self> {
        let err = crate::io_err("prepare the staging directory");
        std::fs::create_dir_all(root).map_err(&err)?;
        for old in std::fs::read_dir(root).map_err(&err)?.flatten() {
            let name = old.file_name();
            let Some(dir) = name.to_str().and_then(|n| n.strip_suffix(".lock")).map(|n| root.join(n)) else {
                continue;
            };
            // Whoever still holds its lock is alive.
            if File::open(old.path()).is_ok_and(|f| lock(&f)) {
                let _ = std::fs::remove_dir_all(dir);
                let _ = std::fs::remove_file(old.path());
            }
        }
        static SERIAL: AtomicU64 = AtomicU64::new(0);
        let name = format!("{}-{:x}-{}", std::process::id(), crate::now_ms(), SERIAL.fetch_add(1, Relaxed));
        let dir = root.join(&name);
        // Locked under another name first, so that nobody mistakes it for a crashed one's.
        let fresh = root.join(format!("{name}.new"));
        let file = File::create(&fresh).map_err(&err)?;
        lock(&file);
        std::fs::rename(&fresh, root.join(format!("{name}.lock"))).map_err(&err)?;
        std::fs::create_dir_all(&dir).map_err(&err)?;
        Ok(Self { dir, lock: Some(file) })
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
        let _ = std::fs::remove_file(self.dir.with_extension("lock"));
        drop(self.lock.take());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_crashed_nodes_files_go_and_a_live_ones_stay() {
        let root = tempfile::tempdir().unwrap();
        let live = Scratch::new(root.path()).unwrap();
        std::fs::write(live.dir.join("a"), "x").unwrap();
        let crashed = Scratch::new(root.path()).unwrap();
        std::fs::write(crashed.dir.join("b"), "y").unwrap();
        let dir = crashed.dir.clone();
        // The kernel lets go of the lock when a process dies, and nothing else happens.
        let mut crashed = std::mem::ManuallyDrop::new(crashed);
        drop(crashed.lock.take());
        assert!(dir.exists());
        let next = Scratch::new(root.path()).unwrap();
        assert!(!dir.exists() && live.dir.join("a").exists() && next.dir.exists());
    }

    #[test]
    fn ranges_are_cut_out_of_blocks() {
        let data: Vec<u8> = (0..2 * BLOCK + 100).map(|i| (i % 251) as u8).collect();
        let blocks: Vec<Bytes> = data.chunks(BLOCK as usize).map(Bytes::copy_from_slice).collect();
        let want = |r: Range<u64>| Bytes::copy_from_slice(&data[r.start as usize..r.end as usize]);
        for r in [5..10, BLOCK - 3..BLOCK] {
            assert_eq!(cut(&blocks[..1], 0, &r), Some(want(r)));
        }
        let across = BLOCK - 7..2 * BLOCK + 9;
        assert_eq!(cut(&blocks, 0, &across), Some(want(across)));
        assert_eq!(cut(&blocks[2..], 2, &(2 * BLOCK..2 * BLOCK + 100)), Some(want(2 * BLOCK..2 * BLOCK + 100)));
        // Past the end of the object.
        assert_eq!(cut(&blocks[2..], 2, &(2 * BLOCK..2 * BLOCK + 101)), None);
    }

    #[test]
    fn secrets_stay_out_of_debug_output() {
        let cfg = S3Config { secret_key: "hunter2".into(), ..S3Config::default() };
        let text = format!("{cfg:?}");
        assert!(!text.contains("hunter2") && !text.contains("trkstore") && text.contains("127.0.0.1:9000/trk"));
    }

    #[test]
    fn missing_blocks_coalesce_contiguous_and_small_gaps_up_to_bulk() {
        // 24 consecutive cold blocks (6 MiB) coalesce into 1 run instead of 24 GETs.
        let nums: Vec<u64> = (0..24).collect();
        let runs = missing_block_runs(&nums, &[false; 24]);
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].len(), 24);

        // Cached block in the middle (1-block gap == GAP) stays coalesced; large gap splits.
        let nums = [0, 1, 2, 10, 11];
        let cached = [false, true, false, false, false];
        let runs = missing_block_runs(&nums, &cached);
        assert_eq!(runs, vec![vec![(0, 0), (2, 2)], vec![(3, 10), (4, 11)]]);

        // Runs split at BULK / BLOCK (32 blocks = 8 MiB).
        let nums: Vec<u64> = (0..40).collect();
        let runs = missing_block_runs(&nums, &[false; 40]);
        assert_eq!(runs.len(), 2);
        assert_eq!((runs[0].len(), runs[1].len()), (32, 8));
    }
}
