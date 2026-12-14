use std::collections::HashMap;

use async_nats::HeaderMap;
use async_nats::header::NATS_MESSAGE_ID;
use uuid::{Builder, Uuid};

#[cfg(feature = "nats")]
use crate::QueueTopology;
use crate::error::Result;
#[cfg(feature = "nats")]
use crate::publisher_internal::shard_for_key;
#[cfg(feature = "nats")]
use crate::topic::Topic;

use super::headers::{SEQUENCE_KEY_HEADER, header_name, header_value};

/// The `Nats-Msg-Id` of a fresh publish: a version 4 UUID built from random
/// bytes the thread-local CSPRNG draws.
///
/// JetStream de-duplicates on the id, so a party that can publish to the stream
/// and predict an id could publish it ahead of the message and have the message
/// dropped as a duplicate. A CSPRNG draw gives away nothing about the next one,
/// and the generator reseeds from the OS now and then, so a publish makes no
/// call to the OS of its own. The id is a plain string, so a retry copy's
/// `-r{n}` and a dead letter's `-dlq` extend it as they extend any id.
///
/// `rand`'s `ThreadRng` is not reseeded on `fork`, so a child process forked
/// from a thread that has drawn ids repeats the ids that thread draws next,
/// and JetStream drops the later publish of a pair inside its duplicate
/// window.
fn new_message_id() -> Uuid {
    Builder::from_random_bytes(rand::random()).into_uuid()
}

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
