// SPDX-License-Identifier: MIT OR Apache-2.0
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
