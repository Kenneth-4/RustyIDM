use reqwest::header::{
    ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, ETAG, LAST_MODIFIED, RANGE,
};
use reqwest::{Client, StatusCode};
use url::Url;

use crate::types::ProbeInfo;

/// Probes a URL to determine final redirect target, byte size, range capability,
/// validator headers, and a sanitized Windows-safe filename.
pub async fn probe_url(
    client: &Client,
    raw_url: &str,
    preferred_name: Option<&str>,
) -> Result<ProbeInfo, reqwest::Error> {
    let mut final_url = raw_url.to_string();
    let mut total_size: Option<u64> = None;
    let mut supports_ranges = false;
    let mut etag: Option<String> = None;
    let mut last_modified: Option<String> = None;
    let mut content_disposition: Option<String> = None;

    // We start with HEAD because many servers advertise Accept-Ranges and
    // Content-Length cleanly without forcing us to open and discard a body stream.
    if let Ok(head_resp) = client.head(raw_url).send().await {
        if head_resp.status().is_success() {
            final_url = head_resp.url().to_string();
            let headers = head_resp.headers();
            total_size = parse_content_length(headers);
            supports_ranges = header_str(headers, ACCEPT_RANGES)
                .map(|v| v.eq_ignore_ascii_case("bytes"))
                .unwrap_or(false);
            etag = header_str(headers, ETAG).map(str::to_string);
            last_modified = header_str(headers, LAST_MODIFIED).map(str::to_string);
            content_disposition = header_str(headers, CONTENT_DISPOSITION).map(str::to_string);
        }
    }

    // Many CDNs reject HEAD (403/405) or omit Accept-Ranges on HEAD responses.
    // Sending a 1-byte Range GET is the standard IDM fallback to verify 206 support
    // and extract total length from `Content-Range: bytes 0-0/<total>`.
    if !supports_ranges || total_size.is_none() {
        let range_resp = client
            .get(&final_url)
            .header(RANGE, "bytes=0-0")
            .send()
            .await?
            .error_for_status()?;

        final_url = range_resp.url().to_string();
        let status = range_resp.status();
        let headers = range_resp.headers();

        if etag.is_none() {
            etag = header_str(headers, ETAG).map(str::to_string);
        }
        if last_modified.is_none() {
            last_modified = header_str(headers, LAST_MODIFIED).map(str::to_string);
        }
        if content_disposition.is_none() {
            content_disposition = header_str(headers, CONTENT_DISPOSITION).map(str::to_string);
        }

        if status == StatusCode::PARTIAL_CONTENT {
            supports_ranges = true;
            if let Some(cr) = header_str(headers, CONTENT_RANGE) {
                if let Some(parsed_total) = parse_content_range_total(cr) {
                    total_size = Some(parsed_total);
                }
            }
            if total_size.is_none() {
                total_size = parse_content_length(headers);
            }
        } else {
            // Server ignored our Range header and returned 200 OK; we must fall
            // back to a single stream rather than corrupting offsets.
            supports_ranges = false;
            if total_size.is_none() {
                total_size = parse_content_length(headers).or_else(|| range_resp.content_length());
            }
        }
        // Dropping `range_resp` here closes the stream immediately without draining body.
    }

    let file_name = resolve_filename(preferred_name, content_disposition.as_deref(), &final_url);

    Ok(ProbeInfo {
        final_url,
        file_name,
        total_size,
        supports_ranges,
        etag,
        last_modified,
    })
}

fn header_str(headers: &reqwest::header::HeaderMap, name: reqwest::header::HeaderName) -> Option<&str> {
    headers.get(name).and_then(|v| v.to_str().ok()).map(str::trim)
}

fn parse_content_length(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    header_str(headers, CONTENT_LENGTH).and_then(|v| v.parse::<u64>().ok())
}

/// Parses the total byte count from headers like `bytes 0-0/1048576`.
pub fn parse_content_range_total(value: &str) -> Option<u64> {
    let (_, total_part) = value.split_once('/')?;
    let trimmed = total_part.trim();
    if trimmed == "*" {
        return None;
    }
    trimmed.parse::<u64>().ok()
}

/// Resolves a filesystem-safe filename from user override, Content-Disposition, or URL path.
pub fn resolve_filename(
    preferred_name: Option<&str>,
    content_disposition: Option<&str>,
    final_url: &str,
) -> String {
    if let Some(custom) = preferred_name.map(str::trim).filter(|s| !s.is_empty()) {
        return sanitize_filename(custom);
    }

    if let Some(cd) = content_disposition {
        if let Some(name) = parse_content_disposition_filename(cd) {
            let cleaned = sanitize_filename(&name);
            if !cleaned.is_empty() {
                return cleaned;
            }
        }
    }

    if let Ok(parsed) = Url::parse(final_url) {
        if let Some(segments) = parsed.path_segments() {
            if let Some(last) = segments.rev().find(|s| !s.is_empty()) {
                let decoded = percent_decode(last);
                let cleaned = sanitize_filename(&decoded);
                if !cleaned.is_empty() {
                    return cleaned;
                }
            }
        }
    }

    "download.bin".to_string()
}

fn parse_content_disposition_filename(header: &str) -> Option<String> {
    // Prefer RFC 5987 `filename*=` when servers provide both forms.
    for part in header.split(';') {
        let trimmed = part.trim();
        if let Some(rest) = trimmed.strip_prefix("filename*=") {
            let val = rest.trim().trim_matches('"');
            let encoded = val.split("''").nth(1).unwrap_or(val);
            let decoded = percent_decode(encoded);
            if !decoded.is_empty() {
                return Some(decoded);
            }
        }
    }

    for part in header.split(';') {
        let trimmed = part.trim();
        if let Some(rest) = trimmed.strip_prefix("filename=") {
            let val = rest.trim().trim_matches('"');
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }

    None
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((h << 4) | l);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Strips Windows-forbidden path characters so remote headers can never escape `save_dir`.
pub fn sanitize_filename(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        let invalid = matches!(
            ch,
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*'
        ) || ch.is_control();
        if invalid {
            out.push('_');
        } else {
            out.push(ch);
        }
    }
    let trimmed = out.trim().trim_matches('.').trim();
    if trimmed.is_empty() {
        "download.bin".to_string()
    } else {
        trimmed.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_content_range_totals() {
        assert_eq!(parse_content_range_total("bytes 0-0/4194304"), Some(4_194_304));
        assert_eq!(parse_content_range_total("bytes 0-1023/*"), None);
    }

    #[test]
    fn resolves_and_sanitizes_filenames() {
        assert_eq!(
            resolve_filename(
                None,
                Some("attachment; filename=\"rust installer:v1.exe\""),
                "https://example.com/dl"
            ),
            "rust installer_v1.exe"
        );
        assert_eq!(
            resolve_filename(None, None, "https://example.com/files/my%20archive.zip?token=1"),
            "my archive.zip"
        );
    }
}
