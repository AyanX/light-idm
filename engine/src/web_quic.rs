use std::time::Duration;

use reqwest::{
    Client, Response, StatusCode, Url, Version,
    header::{self, HeaderMap},
};

const PROBE_TIMEOUT: Duration = Duration::from_millis(750);
const DEFAULT_MAX_AGE: u64 = 86_400;

/// Try a single QUIC stream, leaving the original HTTP response available on failure.
/// Range workers keep their HTTP/1.1 sockets and never share this QUIC stream.
pub(crate) async fn prefer_quic(
    client: &Client,
    url: &Url,
    headers: &HeaderMap,
    tcp_response: &Response,
) -> Option<Response> {
    if url.scheme() != "https"
        || tcp_response.status() != StatusCode::OK
        || tcp_response.url() != url
        || headers.contains_key(header::HOST)
        || !advertises_http3(url, tcp_response.headers())
    {
        return None;
    }

    let request = client
        .get(url.clone())
        .headers(http3_headers(headers))
        .version(Version::HTTP_3);
    let response = tokio::time::timeout(PROBE_TIMEOUT, request.send())
        .await
        .ok()?
        .ok()?;
    (response.version() == Version::HTTP_3
        && response.status() == StatusCode::OK
        && response.url() == url
        && response
            .headers()
            .get(header::CONTENT_ENCODING)
            .is_none_or(|value| value == "identity")
        && tcp_response
            .content_length()
            .is_none_or(|size| response.content_length() == Some(size)))
    .then_some(response)
}

fn http3_headers(headers: &HeaderMap) -> HeaderMap {
    let mut forwarded = headers.clone();
    for value in headers.get_all(header::CONNECTION) {
        if let Ok(value) = value.to_str() {
            for token in value.split(',') {
                forwarded.remove(token.trim_ascii());
            }
        }
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "transfer-encoding",
        "upgrade",
        "te",
        "range",
        "if-range",
    ] {
        forwarded.remove(name);
    }
    forwarded
}

fn advertises_http3(url: &Url, headers: &HeaderMap) -> bool {
    let (Some(origin_host), Some(origin_port)) = (url.host_str(), url.port_or_known_default()) else {
        return false;
    };
    let alternatives = headers.get_all(header::ALT_SVC);
    if alternatives.iter().any(|value| value == "clear") {
        return false;
    }
    let age = headers
        .get(header::AGE)
        .and_then(|value| value.to_str().ok())
        .and_then(|age| age.parse::<u64>().ok())
        .unwrap_or(0);

    alternatives
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| split_quoted(value, ','))
        .any(|alternative| {
            let mut fields = split_quoted(alternative, ';');
            let service = fields.next().and_then(|field| field.split_once('='));
            let Some((protocol, authority)) = service else {
                return false;
            };
            if protocol.trim_ascii() != "h3" {
                return false;
            }
            let authority = authority
                .trim_ascii()
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
                .and_then(|value| value.rsplit_once(':'));
            let Some((host, port)) = authority else {
                return false;
            };
            if !(host.is_empty() || host.eq_ignore_ascii_case(origin_host))
                || port.parse::<u16>().ok() != Some(origin_port)
            {
                return false;
            }

            let mut max_age = None;
            for field in fields {
                let Some((name, value)) = field.split_once('=') else {
                    continue;
                };
                if name.trim_ascii().eq_ignore_ascii_case("ma") {
                    if max_age.is_some() {
                        return false;
                    }
                    max_age = value.trim_ascii().trim_matches('"').parse::<u64>().ok();
                    if max_age.is_none() {
                        return false;
                    }
                }
            }
            age < max_age.unwrap_or(DEFAULT_MAX_AGE)
        })
}

fn split_quoted(value: &str, separator: char) -> impl Iterator<Item = &str> {
    let mut quoted = false;
    let mut escaped = false;
    value.split(move |character| {
        if escaped {
            escaped = false;
            return false;
        }
        match character {
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            _ => return character == separator && !quoted,
        }
        false
    })
}

#[cfg(test)]
mod tests {
    use reqwest::header::HeaderValue;

    use super::*;

    #[test]
    fn only_accepts_current_http3_alternatives_at_the_request_authority() {
        let url = Url::parse("https://video.example/file").unwrap();
        let mut headers = HeaderMap::new();
        for (value, expected) in [
            (r#"h2=":443", h3=":443"; ma=60"#, true),
            (r#"h3="VIDEO.EXAMPLE:443"; ma=60"#, true),
            (r#"h3="other.example:443""#, false),
            (r#"h3=":444""#, false),
            (r#"h3-29=":443""#, false),
            (r#"h3=":443"; ma=0"#, false),
            (r#"h3=":443"; ma=invalid"#, false),
            (r#"h2=":443"; x=",h3=\":443\"""#, false),
        ] {
            headers.insert(header::ALT_SVC, HeaderValue::from_static(value));
            assert_eq!(advertises_http3(&url, &headers), expected, "{value}");
        }

        headers.insert(header::ALT_SVC, HeaderValue::from_static(r#"h3=":443"; ma=60"#));
        headers.insert(header::AGE, HeaderValue::from_static("60"));
        assert!(!advertises_http3(&url, &headers));
        headers.remove(header::AGE);
        headers.append(header::ALT_SVC, HeaderValue::from_static("clear"));
        assert!(!advertises_http3(&url, &headers));
    }

    #[test]
    fn only_end_to_end_headers_are_forwarded() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive, x-private"));
        headers.insert("x-private", HeaderValue::from_static("value"));
        headers.insert(header::COOKIE, HeaderValue::from_static("session=value"));
        headers.insert(header::RANGE, HeaderValue::from_static("bytes=0-0"));

        let forwarded = http3_headers(&headers);
        assert_eq!(forwarded.len(), 1);
        assert_eq!(forwarded[header::COOKIE], "session=value");
    }
}

