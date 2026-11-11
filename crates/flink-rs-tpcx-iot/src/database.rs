// SPDX-License-Identifier: MIT OR Apache-2.0
//! Minimal HTTP client for the Machbase Neo REST API used by the runner.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const MAX_HEADER_BYTES: usize = 64 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub(crate) struct DatabaseClient {
    original_url: String,
    authority: String,
    host: String,
    port: u16,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct QueryAggregate {
    pub(crate) rows: u64,
    pub(crate) value_sum: f64,
}

impl DatabaseClient {
    pub(crate) fn parse(url: &str) -> Result<Self, String> {
        let rest = url
            .strip_prefix("http://")
            .ok_or_else(|| format!("database URL must use http://: {url:?}"))?;
        let authority = rest.split('/').next().unwrap_or_default();
        if authority.is_empty()
            || authority.contains('@')
            || authority.contains('?')
            || authority.contains('#')
            || !authority.bytes().all(|byte| {
                byte.is_ascii_alphanumeric()
                    || matches!(byte, b'.' | b'-' | b'_' | b':' | b'[' | b']')
            })
        {
            return Err(format!("invalid database URL authority in {url:?}"));
        }
        let path = rest.strip_prefix(authority).unwrap_or_default();
        if !path.is_empty() && path != "/" {
            return Err(format!("database URL cannot include an API path: {url:?}"));
        }

        let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
            let (host, suffix) = bracketed
                .split_once(']')
                .ok_or_else(|| format!("invalid IPv6 database URL authority: {authority:?}"))?;
            let port = if suffix.is_empty() {
                80
            } else {
                suffix
                    .strip_prefix(':')
                    .ok_or_else(|| format!("invalid database URL port in {authority:?}"))?
                    .parse::<u16>()
                    .map_err(|_| format!("invalid database URL port in {authority:?}"))?
            };
            (host.to_owned(), port)
        } else if let Some((host, port)) = authority.rsplit_once(':') {
            if host.contains(':') {
                return Err(format!("IPv6 addresses must be bracketed in {authority:?}"));
            }
            let port = port
                .parse::<u16>()
                .map_err(|_| format!("invalid database URL port in {authority:?}"))?;
            (host.to_owned(), port)
        } else {
            (authority.to_owned(), 80)
        };
        if host.is_empty() || port == 0 {
            return Err(format!("invalid database URL host or port in {url:?}"));
        }

        Ok(Self {
            original_url: url.to_owned(),
            authority: authority.to_owned(),
            host,
            port,
        })
    }

    pub(crate) fn endpoint(&self) -> &str {
        &self.original_url
    }

    pub(crate) fn identity(&self) -> String {
        format!("{}:{}", self.host.to_ascii_lowercase(), self.port)
    }

    pub(crate) fn create_table(&self, table: &str) -> Result<(), String> {
        let sql = format!(
            "CREATE TAGDATA TABLE IF NOT EXISTS {table} (tagid VARCHAR(255) PRIMARY KEY, time DATETIME BASETIME, value DOUBLE SUMMARIZED, FIELD0 VARCHAR(1024))"
        );
        let body = self.post_form("/db/query", &[("q", &sql)])?;
        ensure_api_success(&body).map_err(|error| self.database_error(error))
    }

    pub(crate) fn append_rows(&self, table: &str, csv: &str) -> Result<(), String> {
        let path = format!("/db/write/{table}?timeformat=ms&method=append");
        let body = self.post(&path, "text/csv", csv.as_bytes())?;
        ensure_api_success(&body).map_err(|error| self.database_error(error))
    }

    pub(crate) fn query_window(
        &self,
        table: &str,
        run_id: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<QueryAggregate, String> {
        let start_ns = i128::from(start_ms)
            .checked_mul(1_000_000)
            .ok_or_else(|| "query start timestamp exceeds the supported range".to_owned())?;
        let end_ns = i128::from(end_ms)
            .checked_mul(1_000_000)
            .ok_or_else(|| "query end timestamp exceeds the supported range".to_owned())?;
        let sql = format!(
            "SELECT COUNT(*), SUM(value) FROM {table} WHERE tagid LIKE '{run_id}%' AND time >= FROM_TIMESTAMP({start_ns}) AND time < FROM_TIMESTAMP({end_ns})"
        );
        let body = self.post_form("/db/query", &[("q", &sql), ("format", "csv")])?;
        parse_query_aggregate(&body).map_err(|error| self.database_error(error))
    }

    pub(crate) fn verify_run(&self, table: &str, run_id: &str) -> Result<QueryAggregate, String> {
        let sql = format!("SELECT COUNT(*), SUM(value) FROM {table} WHERE tagid LIKE '{run_id}%'");
        let body = self.post_form("/db/query", &[("q", &sql), ("format", "csv")])?;
        parse_query_aggregate(&body).map_err(|error| self.database_error(error))
    }

    fn post_form(&self, path: &str, fields: &[(&str, &str)]) -> Result<String, String> {
        let body = fields
            .iter()
            .map(|(key, value)| format!("{}={}", form_encode(key), form_encode(value)))
            .collect::<Vec<_>>()
            .join("&");
        self.post(path, "application/x-www-form-urlencoded", body.as_bytes())
    }

    fn post(&self, path: &str, content_type: &str, body: &[u8]) -> Result<String, String> {
        let mut stream = TcpStream::connect((self.host.as_str(), self.port))
            .map_err(|error| self.database_error(format!("cannot connect: {error}")))?;
        stream
            .set_read_timeout(Some(REQUEST_TIMEOUT))
            .and_then(|()| stream.set_write_timeout(Some(REQUEST_TIMEOUT)))
            .map_err(|error| self.database_error(format!("cannot set socket timeout: {error}")))?;

        let request_head = format!(
            "POST {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\r\n",
            self.authority,
            body.len()
        );
        stream
            .write_all(request_head.as_bytes())
            .and_then(|()| stream.write_all(body))
            .map_err(|error| self.database_error(format!("cannot send request: {error}")))?;
        let response = read_http_response(stream)
            .map_err(|error| self.database_error(format!("invalid HTTP response: {error}")))?;
        if !(200..300).contains(&response.status) {
            let body = String::from_utf8_lossy(&response.body);
            return Err(self.database_error(format!("HTTP {}: {}", response.status, body.trim())));
        }
        String::from_utf8(response.body)
            .map_err(|error| self.database_error(format!("response is not UTF-8: {error}")))
    }

    fn database_error(&self, message: String) -> String {
        format!("{}: {message}", self.original_url)
    }
}

fn ensure_api_success(body: &str) -> Result<(), String> {
    let response: serde_json::Value = serde_json::from_str(body)
        .map_err(|error| format!("database returned invalid JSON: {error}; body={body:?}"))?;
    if response.get("success").and_then(serde_json::Value::as_bool) == Some(true) {
        return Ok(());
    }
    let reason = response
        .get("reason")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("database API reported failure");
    Err(reason.to_owned())
}

fn parse_query_aggregate(body: &str) -> Result<QueryAggregate, String> {
    if body.trim_start().starts_with('{') {
        return Err(ensure_api_success(body)
            .err()
            .unwrap_or_else(|| "expected CSV query results".to_owned()));
    }
    let mut lines = body.lines().filter(|line| !line.trim().is_empty());
    let header = lines
        .next()
        .ok_or_else(|| "database returned an empty query result".to_owned())?;
    if !header.to_ascii_lowercase().contains("count") {
        return Err(format!("unexpected query result header: {header:?}"));
    }
    let Some(row) = lines.next() else {
        return Ok(QueryAggregate::default());
    };
    if lines.next().is_some() {
        return Err("aggregate query returned more than one row".to_owned());
    }
    let (count, sum) = row
        .split_once(',')
        .ok_or_else(|| format!("query result row has no value sum: {row:?}"))?;
    let rows = count
        .trim()
        .parse::<u64>()
        .map_err(|error| format!("invalid query row count {count:?}: {error}"))?;
    let value_sum = if sum.trim().is_empty() || sum.trim().eq_ignore_ascii_case("null") {
        0.0
    } else {
        sum.trim()
            .parse::<f64>()
            .map_err(|error| format!("invalid query value sum {sum:?}: {error}"))?
    };
    if !value_sum.is_finite() {
        return Err("query value sum is not finite".to_owned());
    }
    Ok(QueryAggregate { rows, value_sum })
}

fn form_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'*' => {
                encoded.push(char::from(byte));
            }
            b' ' => encoded.push('+'),
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

mod http;
#[cfg(test)]
use http::decode_chunked;
use http::read_http_response;

#[cfg(test)]
mod tests {
    use super::{
        DatabaseClient, QueryAggregate, decode_chunked, ensure_api_success, form_encode,
        parse_query_aggregate, read_http_response,
    };
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn parses_http_urls_and_rejects_unsupported_parts() {
        assert_eq!(DatabaseClient::parse("http://localhost").unwrap().port, 80);
        assert_eq!(
            DatabaseClient::parse("http://127.0.0.1:5654/")
                .unwrap()
                .port,
            5654
        );
        assert_eq!(
            DatabaseClient::parse("http://[::1]:5654").unwrap().host,
            "::1"
        );
        assert!(DatabaseClient::parse("https://localhost:5654").is_err());
        assert!(DatabaseClient::parse("http://user@localhost:5654").is_err());
        assert!(DatabaseClient::parse("http://localhost:5654/db").is_err());
        assert!(DatabaseClient::parse("http://localhost:0").is_err());
        assert!(DatabaseClient::parse("http://::1:5654").is_err());
        assert!(DatabaseClient::parse("http://localhost:5654\r\nX-Fake: yes").is_err());
    }

    #[test]
    fn form_encoding_handles_spaces_unicode_and_reserved_bytes() {
        assert_eq!(form_encode("a b"), "a+b");
        assert_eq!(form_encode("é&x"), "%C3%A9%26x");
        assert_eq!(form_encode("SELECT 1"), "SELECT+1");
    }

    #[test]
    fn parses_empty_and_populated_aggregate_csv() {
        assert_eq!(
            parse_query_aggregate("COUNT(*),SUM(VALUE)\n").unwrap(),
            QueryAggregate::default()
        );
        assert_eq!(
            parse_query_aggregate("count(*),sum(value)\n2,42\n").unwrap(),
            QueryAggregate {
                rows: 2,
                value_sum: 42.0
            }
        );
        assert_eq!(
            parse_query_aggregate("count(*),sum(value)\n0,\n").unwrap(),
            QueryAggregate::default()
        );
    }

    #[test]
    fn rejects_malformed_aggregate_results_and_api_errors() {
        assert!(parse_query_aggregate("").is_err());
        assert!(parse_query_aggregate("other,sum(value)\n1,2").is_err());
        assert!(parse_query_aggregate("count(*),sum(value)\nnope,2").is_err());
        assert!(parse_query_aggregate("count(*),sum(value)\n1,NaN").is_err());
        assert!(parse_query_aggregate("count(*),sum(value)\n1,2\n2,4").is_err());
        assert!(
            parse_query_aggregate("{\"success\":false,\"reason\":\"bad sql\"}")
                .unwrap_err()
                .contains("bad sql")
        );
        assert!(ensure_api_success("{\"success\":true}").is_ok());
        assert!(ensure_api_success("{\"success\":false,\"reason\":\"failed\"}").is_err());
        assert!(ensure_api_success("not json").is_err());
    }

    #[test]
    fn decodes_chunked_response_and_rejects_bad_chunks() {
        assert_eq!(
            decode_chunked(b"4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n").unwrap(),
            b"Wikipedia"
        );
        assert_eq!(
            decode_chunked(b"4;ext=x\r\nWiki\r\n0\r\n\r\n").unwrap(),
            b"Wiki"
        );
        assert!(decode_chunked(b"z\r\n").is_err());
        assert!(decode_chunked(b"4\r\nWi").is_err());
        assert!(decode_chunked(b"4\r\nWikiXX0\r\n\r\n").is_err());
    }

    #[test]
    fn reads_content_length_and_chunked_http_responses() {
        let content_length = spawn_http_response(
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK",
        );
        let response = read_http_response(content_length).unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"OK");

        let chunked = spawn_http_response(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2\r\nOK\r\n0\r\n\r\n",
        );
        assert_eq!(read_http_response(chunked).unwrap().body, b"OK");

        let chunked_with_length = spawn_http_response(
            "HTTP/1.1 200 OK\r\nContent-Length: invalid\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2\r\nOK\r\n0\r\n\r\n",
        );
        assert_eq!(read_http_response(chunked_with_length).unwrap().body, b"OK");
    }

    #[test]
    fn append_request_sends_headerless_rows_without_skipping_the_first_line() {
        let (url, request) = spawn_capture_request(
            "HTTP/1.1 200 OK\r\nContent-Length: 16\r\nConnection: close\r\n\r\n{\"success\":true}",
        );
        let client = DatabaseClient::parse(&url).unwrap();
        client
            .append_rows("SENSOR_DATA", "sensor-1,1,2,x\n")
            .unwrap();
        let request = request.join().unwrap();
        assert!(
            request.starts_with("POST /db/write/SENSOR_DATA?timeformat=ms&method=append HTTP/1.1")
        );
        assert!(!request.contains("header=skip"));
        assert!(request.ends_with("sensor-1,1,2,x\n"));
    }

    fn spawn_http_response(response: &'static str) -> std::net::TcpStream {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.write_all(response.as_bytes()).unwrap();
        });
        std::net::TcpStream::connect(address).unwrap()
    }

    fn spawn_capture_request(response: &'static str) -> (String, thread::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut chunk = [0_u8; 4096];
            loop {
                let read = stream.read(&mut chunk).unwrap();
                assert_ne!(read, 0, "request closed before its body was complete");
                request.extend_from_slice(&chunk[..read]);
                let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n")
                else {
                    continue;
                };
                let headers = std::str::from_utf8(&request[..header_end]).unwrap();
                let body_length = headers
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length: ")
                            .map(str::to_owned)
                    })
                    .unwrap()
                    .parse::<usize>()
                    .unwrap();
                if request.len() >= header_end + 4 + body_length {
                    break;
                }
            }
            stream.write_all(response.as_bytes()).unwrap();
            String::from_utf8(request).unwrap()
        });
        (
            format!("http://{}:{}", address.ip(), address.port()),
            server,
        )
    }
}
