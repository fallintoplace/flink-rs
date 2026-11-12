// SPDX-License-Identifier: MIT OR Apache-2.0
//! Strict HTTP response framing and chunked body decoding.

use super::*;

pub(super) struct HttpResponse {
    pub(super) status: u16,
    pub(super) body: Vec<u8>,
}

pub(super) fn read_http_response(mut stream: TcpStream) -> Result<HttpResponse, String> {
    let mut bytes = Vec::new();
    let header_end = loop {
        if let Some(index) = find_subslice(&bytes, b"\r\n\r\n") {
            break index;
        }
        if bytes.len() >= MAX_HEADER_BYTES {
            return Err("HTTP headers exceed the size limit".to_owned());
        }
        let mut chunk = [0_u8; 4096];
        let read = stream
            .read(&mut chunk)
            .map_err(|error| format!("cannot read HTTP headers: {error}"))?;
        if read == 0 {
            return Err("HTTP response ended before its headers".to_owned());
        }
        bytes.extend_from_slice(&chunk[..read]);
    };

    let head = std::str::from_utf8(&bytes[..header_end])
        .map_err(|error| format!("HTTP headers are not UTF-8: {error}"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| "HTTP status line is missing".to_owned())?;
    let mut status_parts = status_line.split_whitespace();
    let version = status_parts.next().unwrap_or_default();
    if !version.starts_with("HTTP/") {
        return Err(format!("invalid HTTP status line: {status_line:?}"));
    }
    let status = status_parts
        .next()
        .ok_or_else(|| "HTTP status code is missing".to_owned())?
        .parse::<u16>()
        .map_err(|error| format!("invalid HTTP status code: {error}"))?;
    let mut content_length = None;
    let mut is_chunked = false;
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| format!("invalid HTTP header: {line:?}"))?;
        if name.eq_ignore_ascii_case("content-length") {
            content_length = Some(value.trim().to_owned());
        } else if name.eq_ignore_ascii_case("transfer-encoding")
            && value.to_ascii_lowercase().contains("chunked")
        {
            is_chunked = true;
        }
    }

    let body_start = header_end + 4;
    let mut body = bytes.split_off(body_start);
    if is_chunked {
        let remaining = MAX_RESPONSE_BYTES
            .saturating_add(1)
            .saturating_sub(body.len());
        stream
            .take(remaining as u64)
            .read_to_end(&mut body)
            .map_err(|error| format!("cannot read chunked HTTP body: {error}"))?;
        body = decode_chunked(&body)?;
    } else if let Some(length) = content_length {
        let length = length
            .parse::<usize>()
            .map_err(|error| format!("invalid Content-Length: {error}"))?;
        {
            if length > MAX_RESPONSE_BYTES {
                return Err("HTTP body exceeds the size limit".to_owned());
            }
            if body.len() > length {
                body.truncate(length);
            }
            if body.len() < length {
                let remaining = length - body.len();
                let mut extra = vec![0; remaining];
                stream
                    .read_exact(&mut extra)
                    .map_err(|error| format!("cannot read HTTP body: {error}"))?;
                body.extend_from_slice(&extra);
            }
        }
    } else {
        let remaining = MAX_RESPONSE_BYTES
            .saturating_add(1)
            .saturating_sub(body.len());
        stream
            .take(remaining as u64)
            .read_to_end(&mut body)
            .map_err(|error| format!("cannot read HTTP body: {error}"))?;
    }
    if body.len() > MAX_RESPONSE_BYTES {
        return Err("HTTP body exceeds the size limit".to_owned());
    }
    Ok(HttpResponse { status, body })
}

pub(super) fn decode_chunked(bytes: &[u8]) -> Result<Vec<u8>, String> {
    let mut decoded = Vec::new();
    let mut offset = 0;
    loop {
        let line_end = find_subslice(&bytes[offset..], b"\r\n")
            .ok_or_else(|| "chunk size line is incomplete".to_owned())?
            + offset;
        let size_text = std::str::from_utf8(&bytes[offset..line_end])
            .map_err(|error| format!("chunk size is not UTF-8: {error}"))?
            .split(';')
            .next()
            .unwrap_or_default()
            .trim();
        let chunk_size = usize::from_str_radix(size_text, 16)
            .map_err(|error| format!("invalid chunk size {size_text:?}: {error}"))?;
        offset = line_end + 2;
        if chunk_size == 0 {
            if bytes.get(offset..offset + 2) != Some(b"\r\n")
                && find_subslice(&bytes[offset..], b"\r\n\r\n").is_none()
            {
                return Err("chunked response trailers are incomplete".to_owned());
            }
            return Ok(decoded);
        }
        let chunk_end = offset
            .checked_add(chunk_size)
            .ok_or_else(|| "chunk size exceeds the supported range".to_owned())?;
        let chunk = bytes
            .get(offset..chunk_end)
            .ok_or_else(|| "chunk body is incomplete".to_owned())?;
        decoded.extend_from_slice(chunk);
        if decoded.len() > MAX_RESPONSE_BYTES {
            return Err("decoded HTTP body exceeds the size limit".to_owned());
        }
        if bytes.get(chunk_end..chunk_end + 2) != Some(b"\r\n") {
            return Err("chunk body has no terminating CRLF".to_owned());
        }
        offset = chunk_end + 2;
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}
