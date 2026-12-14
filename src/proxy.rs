use std::{fmt, net::IpAddr, time::Duration};

use anyhow::{Context, Result, bail};
use base64::Engine as _;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use url::{Host, Url};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_RESPONSE_HEADER_BYTES: usize = 16 * 1024;

/// Parsed HTTP CONNECT proxy configuration.
///
/// `Debug` intentionally redacts credentials so proxy secrets are never logged.
#[derive(Clone, PartialEq, Eq)]
pub struct ProxyConfig {
    pub host: String,
    pub port: u16,
    basic_auth_header: Option<String>,
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("has_auth", &self.basic_auth_header.is_some())
            .finish()
    }
}

impl ProxyConfig {
    /// Parse an HTTP proxy URL such as `http://host:port` or `http://user:pass@host:port`.
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        let url = Url::parse(trimmed).context("invalid proxy URL (expected http://host:port)")?;

        if url.scheme() != "http" {
            bail!(
                "unsupported proxy scheme '{}' (expected http://host:port for HTTP CONNECT)",
                url.scheme()
            );
        }

        let host = match url.host() {
            Some(Host::Domain(d)) if !d.is_empty() => d.to_owned(),
            Some(Host::Ipv4(ip)) => ip.to_string(),
            Some(Host::Ipv6(ip)) => ip.to_string(),
            _ => bail!("proxy URL is missing host"),
        };

        let port = url.port_or_known_default().unwrap_or(80);

        let basic_auth_header = if !url.username().is_empty() || url.password().is_some() {
            let user = percent_decode(url.username())?;
            let pass = percent_decode(url.password().unwrap_or_default())?;
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
            Some(format!("Basic {encoded}"))
        } else {
            None
        };

        Ok(Self {
            host,
            port,
            basic_auth_header,
        })
    }

    pub fn basic_auth_header(&self) -> Option<&str> {
        self.basic_auth_header.as_deref()
    }
}

/// Mask a proxy URL for display in HTML/JSON report metadata:
/// - Never includes credentials or port numbers.
/// - Masks IPv4 addresses to `/24` (`a.b.c.0/24`) and IPv6 to `/48`.
/// - Redacts arbitrary hostnames so private proxy endpoints are not exposed.
pub fn mask_proxy_for_display(raw: &str) -> String {
    let Ok(cfg) = ProxyConfig::parse(raw) else {
        return "HTTP CONNECT proxy (configured)".to_owned();
    };
    match cfg.host.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => {
            let [a, b, c, _] = v4.octets();
            format!("HTTP CONNECT ({a}.{b}.{c}.0/24)")
        }
        Ok(IpAddr::V6(v6)) => {
            let segs = v6.segments();
            format!(
                "HTTP CONNECT ({:x}:{:x}:{:x}::/48)",
                segs[0], segs[1], segs[2]
            )
        }
        Err(_) => "HTTP CONNECT (<redacted-host>)".to_owned(),
    }
}

/// Format `host:port`, bracketing bare IPv6 literals per RFC 9110 authority syntax.
pub fn format_host_port(host: &str, port: u16) -> String {
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    if bare.contains(':') {
        format!("[{bare}]:{port}")
    } else {
        format!("{bare}:{port}")
    }
}

/// Build an HTTP/1.1 `CONNECT` tunnel request for `target_host:target_port`.
pub fn build_connect_request(
    target_host: &str,
    target_port: u16,
    basic_auth_header: Option<&str>,
) -> String {
    let authority = format_host_port(target_host, target_port);
    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some(auth) = basic_auth_header {
        req.push_str("Proxy-Authorization: ");
        req.push_str(auth);
        req.push_str("\r\n");
    }
    req.push_str("Proxy-Connection: Keep-Alive\r\n\r\n");
    req
}

/// Parse the HTTP status code from a `CONNECT` response header block and ensure it is 2xx.
pub fn parse_connect_status_line(response_head: &str) -> Result<u16> {
    let status_line = response_head
        .lines()
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .context("empty HTTP CONNECT response from proxy")?;

    let mut parts = status_line.split_whitespace();
    let version = parts
        .next()
        .context("malformed HTTP CONNECT status line (missing HTTP version)")?;
    if !version.starts_with("HTTP/1.") && version != "HTTP/2" {
        bail!("unexpected HTTP CONNECT response version: {version}");
    }

    let code_str = parts
        .next()
        .context("malformed HTTP CONNECT status line (missing status code)")?;
    let status_code: u16 = code_str
        .parse()
        .with_context(|| format!("invalid HTTP CONNECT status code: {code_str}"))?;

    if status_code == 407 {
        bail!("HTTP CONNECT proxy authentication required (HTTP 407)");
    }
    if !(200..300).contains(&status_code) {
        let reason: Vec<&str> = parts.collect();
        let reason_str = reason.join(" ");
        bail!("HTTP CONNECT tunnel rejected by proxy (HTTP {status_code} {reason_str})");
    }

    Ok(status_code)
}

/// Open a raw TCP tunnel to `target_host:target_port` via an HTTP CONNECT proxy.
///
/// The returned `TcpStream` is positioned immediately after the proxy's `\r\n\r\n`
/// response boundary with zero over-read, ready for TLS handshakes (gRPC / WSS).
pub async fn connect_via_http_proxy(
    proxy_url: &str,
    target_host: &str,
    target_port: u16,
) -> Result<TcpStream> {
    let cfg = ProxyConfig::parse(proxy_url)?;
    tokio::time::timeout(CONNECT_TIMEOUT, async move {
        let mut stream = TcpStream::connect((cfg.host.as_str(), cfg.port))
            .await
            .context("failed to establish TCP connection to HTTP proxy")?;
        let _ = stream.set_nodelay(true);

        let request = build_connect_request(target_host, target_port, cfg.basic_auth_header());
        stream
            .write_all(request.as_bytes())
            .await
            .context("failed to write HTTP CONNECT request to proxy")?;
        stream
            .flush()
            .await
            .context("failed to flush HTTP CONNECT request to proxy")?;

        // Read strictly up to `\r\n\r\n` one byte at a time so no post-handshake
        // tunnel bytes are accidentally buffered and lost.
        let mut buf = Vec::with_capacity(256);
        let mut byte = [0u8; 1];
        loop {
            let n = stream
                .read(&mut byte)
                .await
                .context("failed to read HTTP CONNECT response from proxy")?;
            if n == 0 {
                bail!("HTTP proxy closed connection before completing CONNECT handshake");
            }
            buf.push(byte[0]);
            if buf.ends_with(b"\r\n\r\n") {
                break;
            }
            if buf.len() >= MAX_RESPONSE_HEADER_BYTES {
                bail!("HTTP CONNECT response header exceeded {MAX_RESPONSE_HEADER_BYTES} bytes");
            }
        }

        let head = std::str::from_utf8(&buf)
            .context("HTTP CONNECT proxy returned non-UTF-8 response headers")?;
        parse_connect_status_line(head)?;

        Ok(stream)
    })
    .await
    .context("HTTP CONNECT proxy handshake timed out")?
}

fn percent_decode(input: &str) -> Result<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                bail!("invalid percent-encoding in proxy credentials");
            }
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3])
                .context("invalid UTF-8 in percent-encoded proxy credentials")?;
            let val = u8::from_str_radix(hex, 16)
                .context("invalid hex digits in percent-encoded proxy credentials")?;
            out.push(val);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).context("proxy credentials are not valid UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn builds_connect_request_without_and_with_auth() {
        let req = build_connect_request("wsdexpri.okx.com", 443, None);
        assert_eq!(
            req,
            "CONNECT wsdexpri.okx.com:443 HTTP/1.1\r\nHost: wsdexpri.okx.com:443\r\nProxy-Connection: Keep-Alive\r\n\r\n"
        );

        let authed = build_connect_request("2001:db8::1", 443, Some("Basic dXNlcjpwYXNz"));
        assert_eq!(
            authed,
            "CONNECT [2001:db8::1]:443 HTTP/1.1\r\nHost: [2001:db8::1]:443\r\nProxy-Authorization: Basic dXNlcjpwYXNz\r\nProxy-Connection: Keep-Alive\r\n\r\n"
        );
    }

    #[test]
    fn parses_connect_status_lines() {
        assert_eq!(
            parse_connect_status_line("HTTP/1.1 200 Connection Established\r\n\r\n").unwrap(),
            200
        );
        assert_eq!(
            parse_connect_status_line("HTTP/1.0 200 OK\r\nProxy-Agent: test\r\n\r\n").unwrap(),
            200
        );

        let err_407 = parse_connect_status_line("HTTP/1.1 407 Proxy Auth Required\r\n\r\n")
            .unwrap_err()
            .to_string();
        assert!(err_407.contains("407"));

        let err_403 = parse_connect_status_line("HTTP/1.1 403 Forbidden\r\n\r\n")
            .unwrap_err()
            .to_string();
        assert!(err_403.contains("403"));

        assert!(parse_connect_status_line("").is_err());
        assert!(parse_connect_status_line("GARBAGE").is_err());
    }

    #[test]
    fn parses_proxy_config_and_redacts_debug() {
        let cfg = ProxyConfig::parse("http://alice:s3cr3t%21@127.0.0.1:7890").unwrap();
        assert_eq!(cfg.host, "127.0.0.1");
        assert_eq!(cfg.port, 7890);
        assert_eq!(
            cfg.basic_auth_header(),
            Some("Basic YWxpY2U6czNjcjN0IQ==") // base64("alice:s3cr3t!")
        );

        let debug_str = format!("{cfg:?}");
        assert!(!debug_str.contains("s3cr3t"));
        assert!(!debug_str.contains("YWxpY2U"));
        assert!(debug_str.contains("has_auth: true"));

        assert!(ProxyConfig::parse("socks5://127.0.0.1:1080").is_err());
    }

    #[test]
    fn masks_proxy_ip_to_slash_24_without_credentials_or_port() {
        let masked = mask_proxy_for_display("http://alice:s3cr3t@198.51.100.42:31280");
        assert_eq!(masked, "HTTP CONNECT (198.51.100.0/24)");
        assert!(!masked.contains("alice"));
        assert!(!masked.contains("s3cr3t"));
        assert!(!masked.contains(".42"));
        assert!(!masked.contains("31280"));

        let masked_host = mask_proxy_for_display("http://user:pw@private-proxy.internal:8080");
        assert_eq!(masked_host, "HTTP CONNECT (<redacted-host>)");
        assert!(!masked_host.contains("private-proxy"));
        assert!(!masked_host.contains("8080"));
    }

    #[tokio::test]
    async fn establishes_tunnel_against_local_mock_http_connect_proxy() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req_buf = vec![0u8; 512];
            let n = sock.read(&mut req_buf).await.unwrap();
            let req = std::str::from_utf8(&req_buf[..n]).unwrap();
            assert!(req.starts_with("CONNECT example.com:443 HTTP/1.1\r\n"));
            assert!(req.contains("Proxy-Authorization: Basic dXNlcjpwYXNz\r\n"));

            sock.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\nHELLO")
                .await
                .unwrap();
            let mut echo = [0u8; 4];
            sock.read_exact(&mut echo).await.unwrap();
            assert_eq!(&echo, b"PING");
            sock.write_all(b"PONG").await.unwrap();
        });

        let proxy_url = format!("http://user:pass@{addr}");
        let mut tunnel = connect_via_http_proxy(&proxy_url, "example.com", 443)
            .await
            .unwrap();

        // Immediately available post-header bytes must not have been over-read!
        let mut banner = [0u8; 5];
        tunnel.read_exact(&mut banner).await.unwrap();
        assert_eq!(&banner, b"HELLO");

        tunnel.write_all(b"PING").await.unwrap();
        let mut reply = [0u8; 4];
        tunnel.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"PONG");

        server.await.unwrap();
    }
}
