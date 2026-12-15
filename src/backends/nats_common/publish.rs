use std::collections::HashMap;

use uuid::Uuid;

use async_nats::HeaderMap;
use async_nats::header::NATS_MESSAGE_ID;

#[cfg(feature = "nats")]
use crate::QueueTopology;
use crate::error::Result;
use crate::publisher_internal::new_message_id;
#[cfg(feature = "nats")]
use crate::publisher_internal::shard_for_key;
#[cfg(feature = "nats")]
use crate::topic::Topic;

use super::headers::{SEQUENCE_KEY_HEADER, header_name, header_value};

/// Resolve the publish subject and, on a sequenced topic, the sequence key.
///
/// The key is returned (not just hashed into the subject) because the
/// consumer needs it to implement `SequenceFailure::FailAll` — the subject
/// only identifies the shard, and a shard holds many keys.
#[cfg(feature = "nats")]
pub(crate) fn resolve_subject_and_key<T: Topic>(
    topology: &'static QueueTopology,
    message: &T::Message,
) -> (String, Option<String>) {
    if let Some(seq) = topology.sequencing()
        && let Some(key_fn) = T::SEQUENCE_KEY_FN
    {
        let key = key_fn(message);
        let shard = shard_for_key(&key, seq.routing_shards());
        return (format!("{}.shard.{shard}", topology.queue()), Some(key));
    }
    (topology.queue().to_string(), None)
}

/// The headers a publish carries. A user header or sequence key NATS
/// cannot carry is a `Validation` error, raised before anything is sent.
/// A fresh message has no `Shove-Retry-Count`: only a retry copy or a dead
/// letter carries one, and a missing count reads as zero.
pub(crate) fn build_headers(
    extra: Option<&HashMap<String, String>>,
    seq_key: Option<&str>,
) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    let id = new_message_id();
    headers.insert(
        NATS_MESSAGE_ID,
        header_value(
            "Nats-Msg-Id",
            id.hyphenated().encode_lower(&mut Uuid::encode_buffer()),
        )?,
    );

    if let Some(extra) = extra {
        for (k, v) in extra {
            headers.insert(header_name(k)?, header_value(k, v)?);
        }
    }

    // After the user headers: the sequence key drives FailAll poisoning, so
    // a caller must not be able to overwrite it.
    if let Some(key) = seq_key {
        headers.insert(SEQUENCE_KEY_HEADER, header_value(SEQUENCE_KEY_HEADER, key)?);
    }

    Ok(headers)
}
