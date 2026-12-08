//! The programmatic service interface for integrating Pagefind into another Rust project.
//!
//! # Examples
//!
//! ```
//! use pagefind::api::{PagefindIndex};
//! use pagefind::options::{PagefindServiceConfig};
//!
//! #[tokio::main]
//! async fn main() {
//!     let options = PagefindServiceConfig::builder()
//!         .keep_index_url(true)
//!         .force_language("en".to_string())
//!         .build();
//!     let mut index = PagefindIndex::new(Some(options)).expect("Options should be valid");
//!     let indexing_response = index
//!         .add_html_file(
//!             Some("test/index.html".into()),
//!             None,
//!             "<html><body><h1>Test content</h1></body></html>".into(),
//!         )
//!         .await;
//!
//!     if let Ok(file) = indexing_response {
//!         println!("Page word count: {}", file.page_word_count);
//!         println!("Page URL: {}", file.page_url);
//!     }
//!
//!     let files_response = index.get_files().await;
//!     if let Ok(files) = files_response {
//!         println!("Have {} files to write to disk", files.len());
//!     }
//! }
//! ```

pub use crate::output::SyntheticFile;
use anyhow::{bail, Result};
use rust_patch::Patch;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use crate::{
    fossick::{parser::DomParserResult, FossickedData, Fossicker},
    options::PagefindServiceConfig,
    PagefindInboundConfig, SearchOptions, SearchState,
};

#[derive(Debug)]
pub struct IndexedFileResponse {
    pub page_word_count: u32,
    pub page_url: String,
    pub page_meta: BTreeMap<String, String>,
}

/// One page as Pagefind parsed it, kept so that a later index can take the
/// page without parsing its HTML again. The same HTML parses to the same
/// record under the same options and Pagefind version; the caller keys it on
/// those. Its URL is the one it is added at, so pages that share their HTML
/// share a record.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PageRecord(FossickedData);

/// A page for [`PagefindIndex::add_pages`]: `(source_path, url, _)`, as for
/// [`PagefindIndex::add_html_file`].
pub enum Page {
    Html(Option<String>, Option<String>, String),
    /// A page parsed before, standing for the HTML it was parsed from.
    Record(Option<String>, Option<String>, PageRecord),
}

pub struct PagefindIndex {
    search_index: Arc<tokio::sync::Mutex<SearchState>>,
}

impl PagefindIndex {
    /// Create a new PagefindIndex instance that files can be added to.
    ///
    /// # Arguments
    /// * `config` - An optional PagefindServiceConfig to override default options for the service.
    ///
    /// # Returns
    /// A PagefindIndex instance if search options are valid, otherwise an Error.
    pub fn new(config: Option<PagefindServiceConfig>) -> Result<Self> {
        let mut service_options: PagefindInboundConfig =
            serde_json::from_str("{}").expect("All fields have serde defaults");

        service_options.service = true;
        if let Some(config) = config {
            service_options = config.apply(service_options);
        }

        let options = SearchOptions::load(service_options)?;
        Ok(Self {
            search_index: Arc::new(tokio::sync::Mutex::new(SearchState::new(options))),
        })
    }

    /// Add an HTML file that isn't on disk into this search index.
    /// Either a filepath or a URL must be provided.
    ///
    /// # Arguments
    /// * `source_path` - The source path of the HTML file if it were to exist on disk.
    /// * `url` - An explicit URL to use, instead of having Pagefind compute the URL based on the `source_path`.
    /// * `content` - The source HTML content of the file to be parsed.
    ///
    /// # Returns
    /// Metadata about the added file if successful, otherwise an Error.
    pub async fn add_html_file(
        &mut self,
        source_path: Option<String>,
        url: Option<String>,
        content: String,
    ) -> Result<IndexedFileResponse> {
        if source_path.is_none() && url.is_none() {
            bail!("Either source_path or url must be provided");
        }

        let file = Fossicker::new_synthetic(source_path.map(PathBuf::from), url, content);
        let state = Arc::clone(&self.search_index);
        let data = tokio::task::spawn_blocking(move || {
            state.blocking_lock().fossick_one(file)
        })
        .await
        .map_err(|e| anyhow::anyhow!("Task join error: {e}"))??;

        Ok(IndexedFileResponse {
            page_word_count: data.fragment.data.word_count as u32,
            page_url: data.fragment.data.url,
            page_meta: data.fragment.data.meta,
        })
    }

    /// Add several pages that aren't on disk, parsing the HTML ones in
    /// parallel. The index is the same as calling [`Self::add_html_file`] for
    /// each in order, a record standing for the HTML it was parsed from, and
    /// the result for each page comes back in that order, with the record of
    /// each page parsed here.
    pub async fn add_pages(
        &mut self,
        pages: Vec<Page>,
    ) -> Result<Vec<Result<(IndexedFileResponse, Option<PageRecord>)>>> {
        let named: Vec<bool> = pages
            .iter()
            .map(|page| !matches!(page, Page::Html(None, None, _) | Page::Record(None, None, _)))
            .collect();

        let state = Arc::clone(&self.search_index);
        let mut parsed = tokio::task::spawn_blocking(move || {
            let mut state = state.blocking_lock();
            let options = &state.options;
            let valid: Vec<_> = pages
                .into_iter()
                .filter_map(|page| match page {
                    Page::Html(None, None, _) | Page::Record(None, None, _) => None,
                    Page::Html(path, url, content) => Some(either::Either::Left(
                        Fossicker::new_synthetic(path.map(PathBuf::from), url, content),
                    )),
                    Page::Record(path, url, PageRecord(mut data)) => {
                        data.url = url.unwrap_or_else(|| {
                            crate::fossick::build_url(&PathBuf::from(path.unwrap()), None, options)
                        });
                        data.fragment.data.url = data.url.clone();
                        Some(either::Either::Right(data))
                    }
                })
                .collect();
            state.fossick_batch(valid, |data, fossicked| {
                let response = IndexedFileResponse {
                    page_word_count: data.fragment.data.word_count as u32,
                    page_url: data.fragment.data.url.clone(),
                    page_meta: data.fragment.data.meta.clone(),
                };
                (response, fossicked.then(|| PageRecord(data.clone())))
            })
        })
        .await
        .map_err(|e| anyhow::anyhow!("Task join error: {e}"))?
        .into_iter();

        Ok(named
            .into_iter()
            .map(|named| match named {
                true => parsed.next().expect("one result per named file"),
                false => Err(anyhow::anyhow!("Either source_path or url must be provided")),
            })
            .collect())
    }

    /// Index a custom record that isn't backed by an HTML file.
    ///
    /// # Arguments
    /// * `url` - The output URL of this record. Pagefind will not alter this.
    /// * `content` - The raw content of this record.
    /// * `language` - What language is this record written in. Expects an ISO 639-1 code.
    /// * `meta` - The metadata to attach to this record. Supplying a `title` is highly recommended.
    /// * `filters` - The filters to attach to this record.
    /// * `sort` - The sort keys to attach to this record.
    ///
    /// # Returns
    /// Metadata about the added record if successful, otherwise an Error.
    pub async fn add_custom_record(
        &mut self,
        url: String,
        content: String,
        language: String,
        meta: Option<BTreeMap<String, String>>,
        filters: Option<BTreeMap<String, Vec<String>>>,
        sort: Option<BTreeMap<String, String>>,
    ) -> Result<IndexedFileResponse> {
        let force_language = self
            .search_index
            .lock()
            .await
            .options
            .force_language
            .clone();
        let data = DomParserResult {
            digest: content,
            filters: filters.unwrap_or_default(),
            sort: sort.unwrap_or_default(),
            meta: meta.unwrap_or_default(),
            anchor_content: BTreeMap::new(),
            anchor_titles: BTreeMap::new(),
            has_custom_body: false,
            force_inclusion: true,
            has_html_element: true,
            has_old_bundle_reference: false,
            has_default_ui_reference: false,
            language: force_language.unwrap_or(language),
        };
        let file = Fossicker::new_with_data(url, data);
        let state = Arc::clone(&self.search_index);
        let data = tokio::task::spawn_blocking(move || {
            state.blocking_lock().fossick_one(file)
        })
        .await
        .map_err(|e| anyhow::anyhow!("Task join error: {e}"))??;

        Ok(IndexedFileResponse {
            page_word_count: data.fragment.data.word_count as u32,
            page_url: data.fragment.data.url,
            page_meta: data.fragment.data.meta,
        })
    }

    /// Index a directory of HTML files from disk.
    ///
    /// # Arguments
    /// * `path` - The path to the directory to index.
    /// * `glob` - A glob pattern to match files in the directory. If not provided, the default glob pattern will be used.
    ///
    /// # Returns
    /// The number of pages indexed if successful, otherwise an Error.
    pub async fn add_directory(&mut self, path: String, glob: Option<String>) -> Result<usize> {
        let defaults: PagefindInboundConfig =
            serde_json::from_str("{}").expect("All fields have serde defaults");
        let glob = glob.unwrap_or(defaults.glob);

        let state = Arc::clone(&self.search_index);
        let page_count = tokio::task::spawn_blocking(move || {
            state.blocking_lock().fossick_many(PathBuf::from(path), glob)
        })
        .await
        .map_err(|e| anyhow::anyhow!("Task join error: {e}"))??;

        Ok(page_count)
    }

    /// Build the search index for this instance and hold it in memory.
    pub async fn build_indexes(&mut self) -> Result<()> {
        self.search_index.lock().await.build_indexes().await
    }

    /// Build the search index for this instance and write the files to disk.
    ///
    /// # Arguments
    /// * `output_path` - The path to write the files to. If not provided, the default output path will be used.
    ///
    /// # Returns
    /// The path files were written to if successful, otherwise an Error.
    pub async fn write_files(&mut self, output_path: Option<String>) -> Result<String> {
        let mut state = self.search_index.lock().await;
        state.build_indexes().await?;
        let resolved_output_path = state.write_files(output_path.map(Into::into)).await;

        Ok(resolved_output_path.to_string_lossy().into())
    }

    /// Build the search index for this instance and return the files as a list of
    /// SyntheticFileResponse.
    ///
    /// # Returns
    /// A list of SyntheticFiles containing the path and content of each file.
    pub async fn get_files(&mut self) -> Result<Vec<SyntheticFile>> {
        let mut state = self.search_index.lock().await;
        state.build_indexes().await?;
        Ok(state.get_files().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_add_file() {
        let options = PagefindServiceConfig::builder()
            .keep_index_url(true)
            .force_language("en".to_string())
            .build();
        let mut index = PagefindIndex::new(Some(options)).unwrap();
        let file_response = index
            .add_html_file(
                Some("test/index.html".into()),
                None,
                "<html><body><h1>Test content</h1></body></html>".into(),
            )
            .await;

        let file = file_response.expect("Adding a file should succeed");
        assert_eq!(file.page_word_count, 2);
        assert_eq!(file.page_url, "/test/index.html");

        let files_response = index.get_files().await;

        let files = files_response.expect("Getting files should succeed");
        let filenames: Vec<_> = files.into_iter().map(|f| f.filename).collect();
        assert!(filenames.contains(&PathBuf::from("pagefind.js")));
        assert!(filenames.contains(&PathBuf::from("pagefind-ui.js")));
        assert!(filenames.contains(&PathBuf::from("pagefind-ui.css")));
        assert!(filenames.contains(&PathBuf::from("wasm.en.pagefind")));
        assert!(filenames.contains(&PathBuf::from("pagefind-entry.json")));
        assert!(filenames
            .iter()
            .any(|f| f.to_string_lossy().ends_with(".pf_meta")));
        assert!(filenames
            .iter()
            .any(|f| f.to_string_lossy().ends_with(".pf_fragment")));
        assert!(filenames
            .iter()
            .any(|f| f.to_string_lossy().ends_with(".pf_index")));
    }

    fn batch_inputs() -> Vec<(Option<String>, Option<String>, String)> {
        let mut files: Vec<(Option<String>, Option<String>, String)> = (0..40)
            .map(|i| {
                let lang = if i % 3 == 0 { "fr" } else { "en" };
                (
                    Some(format!("posts/{i}/index.html")),
                    None,
                    format!("<html lang=\"{lang}\"><body><h1>Page {i}</h1><p>word{i} shared text {}</p></body></html>", "more ".repeat(i)),
                )
            })
            .collect();
        files.push((Some("cjk/index.html".into()), None, "<html lang=\"zh\"><body><p>中文 页面 搜索</p></body></html>".into()));
        files.push((None, None, "<html><body><p>no name</p></body></html>".into()));
        files.push((Some("posts/7/index.html".into()), None, "<html lang=\"en\"><body><p>replaced seven</p></body></html>".into()));
        files.push((None, Some("/explicit/".into()), "<html lang=\"en\"><body><p>explicit url</p></body></html>".into()));
        files
    }

    /// The bundle sorted by file name, with the entry file's languages in key
    /// order: they come from a randomly seeded map, so their order differs
    /// from run to run, while every other byte is stable.
    async fn bundle(index: &mut PagefindIndex) -> Vec<(PathBuf, Vec<u8>)> {
        let mut files: Vec<(PathBuf, Vec<u8>)> = index
            .get_files()
            .await
            .unwrap()
            .into_iter()
            .map(|f| match f.filename.ends_with("pagefind-entry.json") {
                true => {
                    let entry: serde_json::Value = serde_json::from_slice(&f.contents).unwrap();
                    (f.filename, serde_json::to_vec(&entry).unwrap())
                }
                false => (f.filename, f.contents),
            })
            .collect();
        files.sort();
        files
    }

    #[tokio::test]
    async fn a_batch_builds_the_same_bundle_as_adding_files_one_at_a_time() {
        let mut serial = PagefindIndex::new(None).unwrap();
        let mut serial_results = Vec::new();
        for (path, url, content) in batch_inputs() {
            serial_results.push(serial.add_html_file(path, url, content).await);
        }
        let mut batch = PagefindIndex::new(None).unwrap();
        let batch_results = batch.add_pages(html_pages()).await.unwrap();

        assert_eq!(serial_results.len(), batch_results.len());
        for (a, b) in serial_results.iter().zip(&batch_results) {
            match (a, b) {
                (Ok(a), Ok((b, _))) => {
                    assert_eq!(a.page_url, b.page_url);
                    assert_eq!(a.page_word_count, b.page_word_count);
                }
                (Err(_), Err(_)) => {}
                _ => panic!("results differ: {a:?} against {b:?}"),
            }
        }
        assert_eq!(bundle(&mut serial).await, bundle(&mut batch).await);
    }

    fn html_pages() -> Vec<Page> {
        batch_inputs().into_iter().map(|(path, url, content)| Page::Html(path, url, content)).collect()
    }

    /// Records kept from one index and read back build the bundle a parse of
    /// every page builds. Two pages share their HTML, and each record serves
    /// at the page it is added for, so the twins' records are swapped.
    #[tokio::test]
    async fn records_build_the_same_bundle_as_parsing_the_html() {
        let shared = "<html lang=\"en\"><body><p>same words twice</p></body></html>".to_string();
        let mut inputs: Vec<_> = batch_inputs().into_iter().filter(|(path, url, _)| path.is_some() || url.is_some()).collect();
        inputs.push((Some("twin-a/index.html".into()), None, shared.clone()));
        inputs.push((Some("twin-b/index.html".into()), None, shared));

        let mut parsed = PagefindIndex::new(None).unwrap();
        let html = inputs.iter().cloned().map(|(path, url, content)| Page::Html(path, url, content)).collect();
        let mut stored: Vec<Vec<u8>> = parsed.add_pages(html).await.unwrap().into_iter()
            .map(|result| serde_json::to_vec(&result.unwrap().1.expect("a parsed page has a record")).unwrap())
            .collect();
        let last = stored.len() - 1;
        stored.swap(last - 1, last);

        let mut replayed = PagefindIndex::new(None).unwrap();
        let records = inputs.iter().zip(stored).map(|((path, url, _), stored)| {
            Page::Record(path.clone(), url.clone(), serde_json::from_slice(&stored).unwrap())
        });
        for result in replayed.add_pages(records.collect()).await.unwrap() {
            assert!(result.unwrap().1.is_none(), "a record is not parsed again");
        }
        assert_eq!(bundle(&mut parsed).await, bundle(&mut replayed).await);
    }

    /// The bundle's bytes as Pagefind 1.6.0 writes them, compressing each file
    /// in turn; compressing them in parallel must not change one byte.
    #[tokio::test]
    async fn the_bundle_bytes_do_not_depend_on_how_the_files_are_compressed() {
        let mut index = PagefindIndex::new(None).unwrap();
        for (path, url, content) in batch_inputs() {
            let _ = index.add_html_file(path, url, content).await;
        }
        let mut all = Vec::new();
        for (name, contents) in bundle(&mut index).await {
            all.extend_from_slice(name.to_string_lossy().as_bytes());
            all.extend_from_slice(&contents);
        }
        assert_eq!(crate::utils::full_hash(&all), "53d2cfd536266a19baf8575ea1da3dc14321a0");
    }
}
