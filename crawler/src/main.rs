use std::collections::HashSet;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use scraper::{Html, Selector};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use url::Url;

const DEFAULT_SEEDS: &[&str] = &[
    "https://www.amazon.com/",
    "https://docs.rs/",
    "https://www.mozilla.org/",
    "https://www.rust-lang.org/",
    "https://www.wikipedia.org/",
];

const USER_AGENT: &str = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION"));
const MSG_BUF_SIZE: usize = 64;
const MAX_DEPTH: usize = 2;
const MAX_CONCURRENT_REQUESTS: usize = 16;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RESPONSE_BYTES: usize = 5 * 1024 * 1024; // 5 MiB

static LINK_SELECTOR: LazyLock<Selector> = LazyLock::new(|| {
    Selector::parse("a[href]").expect("static CSS selector `a[href]` should always parse")
});

type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Clone)]
struct CrawlConfig {
    max_depth: usize,
    max_concurrent_requests: usize,
    msg_buf_size: usize,
    max_response_bytes: usize,
}

impl Default for CrawlConfig {
    fn default() -> Self {
        Self {
            max_depth: MAX_DEPTH,
            max_concurrent_requests: MAX_CONCURRENT_REQUESTS,
            msg_buf_size: MSG_BUF_SIZE,
            max_response_bytes: MAX_RESPONSE_BYTES,
        }
    }
}

#[derive(Debug)]
struct Msg {
    site: Url,
    link: Url,
}

#[derive(Debug, Default)]
struct DepthReport {
    next_frontier: Vec<Url>,
    succeeded: usize,
    failed: usize,
}

// Use `RUST_LOG=crawler=trace cargo run -p crawler` to show all traces.
// Use `RUST_LOG=crawler=error cargo run -p crawler` to show only error traces.
// Optionally pass seed URLs as positional arguments: `cargo run -p crawler -- https://example.com/`.
#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("crawler=info"));
    tracing_subscriber::fmt()
        // Parses directives from `RUST_LOG` (defaulting to `crawler=info`).
        .with_env_filter(env_filter)
        // Sends tracing logs to stderr so stdout stays clean for discovered links.
        .with_writer(std::io::stderr)
        // Registers this subscriber globally for all tracing in this app.
        .init();

    let seeds = parse_seed_urls(std::env::args().skip(1))?;
    let client = build_client()?;
    let config = CrawlConfig::default();

    let visited = crawl(&client, seeds, &config).await;
    tracing::info!(total_visited = visited.len(), "crawl complete");

    Ok(())
}

fn parse_seed_urls(args: impl Iterator<Item = String>) -> Result<Vec<Url>, BoxError> {
    let raw_seeds: Vec<String> = args.collect();
    if raw_seeds.is_empty() {
        DEFAULT_SEEDS
            .iter()
            .map(|link| parse_http_url(link))
            .collect()
    } else {
        raw_seeds.iter().map(|link| parse_http_url(link)).collect()
    }
}

fn parse_http_url(raw: &str) -> Result<Url, BoxError> {
    let url = Url::parse(raw)?;
    normalize_http_url(url)
        .ok_or_else(|| format!("unsupported URL scheme (expected http or https): {raw}").into())
}

/// Returns `Some(url)` for `http`/`https` URLs with any `#fragment` stripped.
fn normalize_http_url(mut url: Url) -> Option<Url> {
    if !matches!(url.scheme(), "http" | "https") {
        return None;
    }
    url.set_fragment(None);
    Some(url)
}

fn build_client() -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(REQUEST_TIMEOUT)
        .build()
}

async fn crawl(
    client: &reqwest::Client,
    seeds: impl IntoIterator<Item = Url>,
    config: &CrawlConfig,
) -> HashSet<Url> {
    let mut visited = HashSet::new();
    let mut todo = Vec::new();

    for seed in seeds {
        if let Some(normalized) = normalize_http_url(seed)
            && visited.insert(normalized.clone())
        {
            todo.push(normalized);
        }
    }

    for depth in 0..config.max_depth {
        if todo.is_empty() {
            break;
        }
        tracing::info!(depth, sites = todo.len(), "starting crawl depth");
        let report = crawl_sites(client, todo, &mut visited, config).await;
        tracing::info!(
            depth,
            succeeded = report.succeeded,
            failed = report.failed,
            discovered = report.next_frontier.len(),
            "completed crawl depth"
        );
        todo = report.next_frontier;
    }

    visited
}

async fn crawl_sites(
    client: &reqwest::Client,
    sites: impl IntoIterator<Item = Url>,
    visited: &mut HashSet<Url>,
    config: &CrawlConfig,
) -> DepthReport {
    let semaphore = Arc::new(Semaphore::new(config.max_concurrent_requests.max(1)));
    let (tx, mut rx) = mpsc::channel::<Msg>(config.msg_buf_size.max(1));
    let mut tasks = JoinSet::new();

    for site in sites {
        let client = client.clone();
        let semaphore = Arc::clone(&semaphore);
        let tx = tx.clone();
        let max_response_bytes = config.max_response_bytes;

        tasks.spawn(async move {
            let permit = semaphore
                .acquire_owned()
                .await
                .expect("semaphore is never closed");
            let result = fetch_urls(&client, &site, max_response_bytes).await;
            // Release the concurrency slot before awaiting channel backpressure.
            drop(permit);

            match result {
                Ok((final_url, urls)) => {
                    let count = urls.len();
                    tracing::debug!(%site, %final_url, count, "crawled site");
                    for link in urls {
                        if tx
                            .send(Msg {
                                site: site.clone(),
                                link,
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok((site, final_url, count))
                }
                Err(err) => {
                    tracing::warn!(%site, %err, "failed to crawl site");
                    Err((site, err))
                }
            }
        });
    }

    drop(tx);

    let mut next_frontier = Vec::new();
    while let Some(msg) = rx.recv().await {
        println!("site: {} => link: {}", msg.site, msg.link);
        if visited.insert(msg.link.clone()) {
            next_frontier.push(msg.link);
        }
    }

    let mut succeeded = 0usize;
    let mut failed = 0usize;
    let mut redirect_targets = HashSet::new();

    while let Some(join_result) = tasks.join_next().await {
        match join_result {
            Ok(Ok((site, final_url, count))) => {
                succeeded += 1;
                if let Some(normalized_final) = normalize_http_url(final_url)
                    && normalized_final != site
                {
                    visited.insert(normalized_final.clone());
                    redirect_targets.insert(normalized_final);
                }
                tracing::trace!(%site, count, "crawl task finished");
            }
            Ok(Err((_site, _err))) => {
                failed += 1;
            }
            Err(join_err) => {
                failed += 1;
                tracing::error!(error = %join_err, "crawl task panicked or was cancelled");
            }
        }
    }

    if !redirect_targets.is_empty() {
        next_frontier.retain(|url| !redirect_targets.contains(url));
    }

    DepthReport {
        next_frontier,
        succeeded,
        failed,
    }
}

async fn fetch_urls(
    client: &reqwest::Client,
    site: &Url,
    max_response_bytes: usize,
) -> Result<(Url, Vec<Url>), BoxError> {
    let response = client.get(site.clone()).send().await?.error_for_status()?;
    let final_url = response.url().clone();

    if !is_html_content_type(response.headers()) {
        tracing::debug!(
            %site,
            content_type = ?response.headers().get(reqwest::header::CONTENT_TYPE),
            "skipping non-HTML response"
        );
        return Ok((final_url, Vec::new()));
    }

    let Some(body) = read_body_limited(response, max_response_bytes).await? else {
        tracing::debug!(%site, max_response_bytes, "skipping oversized response");
        return Ok((final_url, Vec::new()));
    };

    // Use `spawn_blocking` so CPU-bound HTML parsing does not starve Tokio async worker threads.
    let base_url = final_url.clone();
    let urls = tokio::task::spawn_blocking(move || extract_urls(&base_url, &body)).await?;
    Ok((final_url, urls))
}

fn is_html_content_type(headers: &reqwest::header::HeaderMap) -> bool {
    let Some(content_type) = headers.get(reqwest::header::CONTENT_TYPE) else {
        return true;
    };
    content_type.to_str().is_ok_and(|ct| {
        let media_type = ct.split(';').next().unwrap_or("").trim();
        media_type.eq_ignore_ascii_case("text/html")
            || media_type.eq_ignore_ascii_case("application/xhtml+xml")
    })
}

async fn read_body_limited(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> Result<Option<String>, reqwest::Error> {
    if let Some(len) = response.content_length()
        && len > max_bytes as u64
    {
        return Ok(None);
    }

    let initial_capacity = response
        .content_length()
        .and_then(|len| usize::try_from(len).ok())
        .map_or(0, |len| len.min(max_bytes));
    let mut buf = Vec::with_capacity(initial_capacity);

    while let Some(chunk) = response.chunk().await? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Ok(None);
        }
        buf.extend_from_slice(&chunk);
    }

    Ok(Some(String::from_utf8_lossy(&buf).into_owned()))
}

/// Extracts unique `http`/`https` links from an HTML document, resolving relative `href`s
/// against `base_url` and stripping `#fragment` components.
fn extract_urls(base_url: &Url, html: &str) -> Vec<Url> {
    let doc = Html::parse_document(html);
    let mut seen = HashSet::new();
    let mut discovered = Vec::new();

    for element in doc.select(&LINK_SELECTOR) {
        let Some(href) = element.value().attr("href") else {
            continue;
        };
        let Ok(joined) = base_url.join(href.trim()) else {
            continue;
        };
        let Some(url) = normalize_http_url(joined) else {
            continue;
        };
        if seen.insert(url.clone()) {
            discovered.push(url);
        }
    }

    discovered
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn extract_urls_resolves_relative_filters_schemes_and_deduplicates() {
        let base = Url::parse("https://example.com/docs/intro.html").unwrap();
        let html = r#"
            <html><body>
                <a href="https://rust-lang.org/">Rust</a>
                <a href="/about">About</a>
                <a href="guide.html#section1">Guide 1</a>
                <a href="guide.html#section2">Guide 2</a>
                <a href="//cdn.example.com/page">Protocol relative</a>
                <a href="mailto:user@example.com">Email</a>
                <a href="javascript:void(0)">JS</a>
                <a href="tel:+1234567890">Phone</a>
                <a href="ftp://files.example.com/archive.tar">FTP</a>
                <a>Missing href</a>
                <a href="https://rust-lang.org/#top">Rust duplicate</a>
            </body></html>
        "#;

        let urls = extract_urls(&base, html);
        let expected = vec![
            Url::parse("https://rust-lang.org/").unwrap(),
            Url::parse("https://example.com/about").unwrap(),
            Url::parse("https://example.com/docs/guide.html").unwrap(),
            Url::parse("https://cdn.example.com/page").unwrap(),
        ];
        assert_eq!(urls, expected);
    }

    #[test]
    fn parse_seed_urls_validates_scheme_and_strips_fragments() {
        let defaults = parse_seed_urls(std::iter::empty()).unwrap();
        assert_eq!(defaults.len(), DEFAULT_SEEDS.len());

        let custom =
            parse_seed_urls(["https://example.com/page#frag".to_string()].into_iter()).unwrap();
        assert_eq!(
            custom,
            vec![Url::parse("https://example.com/page").unwrap()]
        );

        assert!(parse_seed_urls(["ftp://example.com/file".to_string()].into_iter()).is_err());
        assert!(parse_seed_urls(["not a url".to_string()].into_iter()).is_err());
    }

    #[test]
    fn is_html_content_type_handles_common_headers() {
        let mut headers = reqwest::header::HeaderMap::new();
        assert!(is_html_content_type(&headers));

        headers.insert(
            reqwest::header::CONTENT_TYPE,
            "text/html; charset=utf-8".parse().unwrap(),
        );
        assert!(is_html_content_type(&headers));

        headers.insert(
            reqwest::header::CONTENT_TYPE,
            "APPLICATION/XHTML+XML".parse().unwrap(),
        );
        assert!(is_html_content_type(&headers));

        headers.insert(
            reqwest::header::CONTENT_TYPE,
            "application/pdf".parse().unwrap(),
        );
        assert!(!is_html_content_type(&headers));

        headers.insert(reqwest::header::CONTENT_TYPE, "image/png".parse().unwrap());
        assert!(!is_html_content_type(&headers));
    }

    async fn spawn_test_server(
        routes: HashMap<String, String>,
    ) -> (
        Url,
        Arc<HashMap<String, AtomicUsize>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = Url::parse(&format!("http://{addr}/")).unwrap();

        let hits: Arc<HashMap<String, AtomicUsize>> = Arc::new(
            routes
                .keys()
                .map(|k| (k.clone(), AtomicUsize::new(0)))
                .collect(),
        );
        let hits_clone = Arc::clone(&hits);
        let routes = Arc::new(routes);

        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let routes = Arc::clone(&routes);
                let hits = Arc::clone(&hits_clone);
                tokio::spawn(async move {
                    let mut req_buf = [0u8; 4096];
                    let Ok(n) = stream.read(&mut req_buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&req_buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/");

                    if let Some(counter) = hits.get(path) {
                        counter.fetch_add(1, Ordering::SeqCst);
                    }

                    let response = routes.get(path).cloned().unwrap_or_else(|| {
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    });
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        (base_url, hits, handle)
    }

    fn html_response(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
    }

    #[tokio::test]
    async fn crawl_deduplicates_cycles_and_survives_errors() {
        let mut routes = HashMap::new();
        routes.insert(
            "/".to_string(),
            html_response(
                r#"<a href="/a">A</a><a href="/broken">Broken</a><a href="/bin">Bin</a><a href="/huge">Huge</a>"#,
            ),
        );
        routes.insert(
            "/a".to_string(),
            html_response(r#"<a href="/">Home</a><a href="/b">B</a><a href="/a#dup">Self</a>"#),
        );
        routes.insert("/b".to_string(), html_response(r#"<a href="/a">A</a>"#));
        routes.insert(
            "/broken".to_string(),
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_string(),
        );
        routes.insert(
            "/bin".to_string(),
            "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: 4\r\nConnection: close\r\n\r\nDATA"
                .to_string(),
        );
        let huge_body = "x".repeat(2048);
        routes.insert("/huge".to_string(), html_response(&huge_body));

        let (base_url, hits, server) = spawn_test_server(routes).await;
        let client = build_client().unwrap();
        let config = CrawlConfig {
            max_depth: 3,
            max_concurrent_requests: 2,
            msg_buf_size: 2,
            max_response_bytes: 512,
        };

        let visited = crawl(&client, [base_url.clone()], &config).await;
        server.abort();

        // Every reachable page should be fetched at most once despite cycles.
        assert_eq!(hits["/"].load(Ordering::SeqCst), 1);
        assert_eq!(hits["/a"].load(Ordering::SeqCst), 1);
        assert_eq!(hits["/b"].load(Ordering::SeqCst), 1);
        assert_eq!(hits["/broken"].load(Ordering::SeqCst), 1);
        assert_eq!(hits["/bin"].load(Ordering::SeqCst), 1);
        assert_eq!(hits["/huge"].load(Ordering::SeqCst), 1);

        assert!(visited.contains(&base_url));
        assert!(visited.contains(&base_url.join("/a").unwrap()));
        assert!(visited.contains(&base_url.join("/b").unwrap()));
        assert!(visited.contains(&base_url.join("/broken").unwrap()));
    }

    #[tokio::test]
    async fn crawl_resolves_relative_links_against_redirected_url() {
        let mut routes = HashMap::new();
        routes.insert(
            "/old".to_string(),
            "HTTP/1.1 302 Found\r\nLocation: /nested/page.html\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_string(),
        );
        routes.insert(
            "/nested/page.html".to_string(),
            html_response(
                r#"<a href="sibling.html">Sibling</a><a href="/nested/page.html">Self</a>"#,
            ),
        );
        routes.insert("/nested/sibling.html".to_string(), html_response(""));

        let (base_url, hits, server) = spawn_test_server(routes).await;
        let client = build_client().unwrap();
        let config = CrawlConfig {
            max_depth: 2,
            max_concurrent_requests: 4,
            msg_buf_size: 8,
            max_response_bytes: 1024,
        };

        let visited = crawl(&client, [base_url.join("/old").unwrap()], &config).await;
        server.abort();

        assert_eq!(hits["/old"].load(Ordering::SeqCst), 1);
        assert_eq!(hits["/nested/page.html"].load(Ordering::SeqCst), 1);
        assert_eq!(hits["/nested/sibling.html"].load(Ordering::SeqCst), 1);
        assert!(visited.contains(&base_url.join("/nested/sibling.html").unwrap()));
    }

    #[tokio::test]
    async fn crawl_skips_oversized_streaming_response_without_content_length() {
        let huge_payload = format!("{}<a href=\"/secret\">Secret</a>", "a".repeat(1024));
        let mut routes = HashMap::new();
        routes.insert(
            "/".to_string(),
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\n\r\n{huge_payload}"
            ),
        );
        routes.insert("/secret".to_string(), html_response(""));

        let (base_url, hits, server) = spawn_test_server(routes).await;
        let client = build_client().unwrap();
        let config = CrawlConfig {
            max_depth: 2,
            max_concurrent_requests: 2,
            msg_buf_size: 4,
            max_response_bytes: 256,
        };

        let visited = crawl(&client, [base_url.clone()], &config).await;
        server.abort();

        assert_eq!(hits["/"].load(Ordering::SeqCst), 1);
        assert_eq!(hits["/secret"].load(Ordering::SeqCst), 0);
        assert!(!visited.contains(&base_url.join("/secret").unwrap()));
    }
}
