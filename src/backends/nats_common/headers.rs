use std::collections::HashMap;
use std::str::FromStr;

use async_nats::HeaderMap;
use async_nats::header::{HeaderName, HeaderValue};

use crate::error::{Result, ShoveError};

pub(crate) const RETRY_COUNT_HEADER: &str = "Shove-Retry-Count";
pub(crate) const DEATH_REASON_HEADER: &str = "Shove-Death-Reason";
pub(crate) const ORIGINAL_QUEUE_HEADER: &str = "Shove-Original-Queue";
pub(crate) const DEATH_COUNT_HEADER: &str = "Shove-Death-Count";
/// Sequence key of a message on a sequenced topic.
///
/// The shard is already encoded in the subject (`{queue}.shard.{n}`), but a
/// shard carries many keys, so `SequenceFailure::FailAll` needs the key itself
/// to poison one sequence without taking out the whole shard. Messages
/// published before this header existed simply carry no key and are therefore
/// never poisoned — `FailAll` degrades to `Skip` for them rather than
/// mis-poisoning.
pub(crate) const SEQUENCE_KEY_HEADER: &str = "Shove-Sequence-Key";

/// `value` as a NATS header value, or a `Validation` error naming `header`
/// when it holds a CR or LF, so invalid header data is refused here rather
/// than reaching the client.
pub(crate) fn header_value(header: &str, value: &str) -> Result<HeaderValue> {
    HeaderValue::from_str(value).map_err(|e| {
        ShoveError::Validation(format!("header {header:?} cannot carry this value: {e}"))
    })
}

/// `name` as a NATS header name, or a `Validation` error when it holds a
/// colon, whitespace, a control or a non-ASCII character, so an invalid name
/// is refused here rather than reaching the client.
pub(crate) fn header_name(name: &str) -> Result<HeaderName> {
    HeaderName::from_str(name)
        .map_err(|e| ShoveError::Validation(format!("{name:?} cannot be a header name: {e}")))
}

/// Converts all header name/value pairs to a HashMap.
pub(crate) fn extract_string_headers(headers: &Option<HeaderMap>) -> HashMap<String, String> {
    let Some(hm) = headers.as_ref() else {
        return HashMap::new();
    };
    let mut out = HashMap::new();
    for (name, values) in hm.iter() {
        if let Some(first) = values.first() {
            out.insert(name.to_string(), first.as_str().to_string());
        }
    }
    out
}

/// The value of header `name`, if present.
pub(crate) fn header_str<'a>(headers: &'a Option<HeaderMap>, name: &str) -> Option<&'a str> {
    headers
        .as_ref()
        .and_then(|h| h.get(name))
        .map(HeaderValue::as_str)
}

/// Header `name` as a `u32`; 0 when missing or unparsable.
pub(crate) fn header_u32(headers: &Option<HeaderMap>, name: &str) -> u32 {
    header_str(headers, name)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// Reads `Shove-Retry-Count` from headers, defaults to 0.
pub(crate) fn get_retry_count(headers: &Option<HeaderMap>) -> u32 {
    header_u32(headers, RETRY_COUNT_HEADER)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_count(value: &str) -> Option<HeaderMap> {
        let mut headers = HeaderMap::new();
        headers.insert(RETRY_COUNT_HEADER, value);
        Some(headers)
    }

    /// A publish stamps no count of its own, so a message that has never been
    /// retried reads as zero retries, as one an earlier version stamped with
    /// `0` does.
    #[test]
    fn a_missing_retry_count_header_reads_as_zero_retries() {
        assert_eq!(get_retry_count(&None), 0);
        assert_eq!(get_retry_count(&Some(HeaderMap::new())), 0);
        assert_eq!(get_retry_count(&with_count("0")), 0);
        assert_eq!(get_retry_count(&with_count("3")), 3);
        assert_eq!(get_retry_count(&with_count("many")), 0);
    }
}
