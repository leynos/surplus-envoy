//! Exercise the wire boundary independently of the Envoy callback schedule.
//! Generate identifiers and envelopes for anthropic_wire, compare classify
//! across growing prefixes and replay partitions through stream_observer.
use crate::{
    anthropic_wire::{thinking_error, valid_id},
    classify::{MAX_HELD_BYTES, Prefix, classify},
    response::ErrorType,
    stream_observer::{Observation, StreamObserver},
};
use proptest::prelude::*;
use serde_json::json;

fn observations(parts: impl Iterator<Item = impl AsRef<[u8]>>) -> Vec<Observation> {
    let mut observer = StreamObserver::default();
    let mut results: Vec<_> = parts
        .filter_map(|part| observer.push(part.as_ref()))
        .collect();
    results.extend(observer.finish());
    results
}

fn valid_ids() -> impl Strategy<Value = String> {
    "[0-9A-Fa-f]{8}(-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}"
}

/// Arbitrary text, identifiers either side of the length limit, and
/// identifiers spoiled by one other character.
fn error_type_names() -> impl Strategy<Value = String> {
    prop_oneof![
        ".{0,80}",
        "[0-9A-Za-z_]{1,48}",
        "[0-9A-Za-z_]{46,51}",
        "[0-9A-Za-z_]{0,20}[^0-9A-Za-z_][0-9A-Za-z_]{0,20}",
    ]
}

fn is_hex_id(value: &str) -> bool {
    value.split('-').map(str::len).eq([8, 4, 4, 4, 12])
        && value
            .split('-')
            .all(|part| u64::from_str_radix(part, 16).is_ok() && !part.starts_with('+'))
}

proptest! {
    #[test]
    fn partitions_preserve_the_only_outcome(
        fragments in prop::collection::vec(prop_oneof![
            prop::collection::vec(any::<u8>(),0..120),
            Just(b"event: error\n".to_vec()),
            Just(b"data: {\"type\":\"message_stop\"}\n\n".to_vec()),
            Just(b"data: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"The `reasoning_content` in the thinking mode must be passed back to the API.\"}}\n\n".to_vec()),
        ],0..14),
        cuts in prop::collection::vec(any::<usize>(),0..64)
    ) {
        let wire = fragments.concat();
        let mut offsets:Vec<_> = cuts.into_iter().map(|n|n%(wire.len()+1)).collect();
        offsets.extend([0,wire.len()]);
        offsets.sort_unstable();
        let expected = observations(std::iter::once(&wire));
        prop_assert_eq!(expected.len(),1);
        prop_assert_eq!(observations(offsets.windows(2).map(|w|&wire[w[0]..w[1]])),expected);
    }

    #[test]
    fn ids_follow_the_wire_grammar(id in prop_oneof![valid_ids(), ".{0,80}", "[a-z0-9-]{36}"]) {
        prop_assert_eq!(valid_id(&id),is_hex_id(&id));
    }

    #[test]
    fn only_exact_envelopes_match(id in valid_ids(), mutation in ".{1,32}") {
        let text=format!("The `reasoning_content` in the thinking mode must be passed back to the API. (request_id: {id}).");
        let body=json!({"type":"error","error":{"type":"invalid_request_error","message":text}});
        prop_assert!(thinking_error(body.to_string().as_bytes()));
        for path in ["/type","/error/type","/error/message","/error"] {
            let mut other=body.clone();
            *other.pointer_mut(path).unwrap()=json!(format!("!{mutation}"));
            prop_assert!(!thinking_error(other.to_string().as_bytes()));
        }
    }

    #[test]
    fn only_short_words_are_logged_as_error_types(name in error_type_names()) {
        let word = name.chars().all(|c| matches!(c, '0'..='9' | 'A'..='Z' | 'a'..='z' | '_'));
        let expected = if word && !name.is_empty() && name.len() <= 48 {
            ErrorType::Identifier(name.clone())
        } else {
            ErrorType::Redacted
        };
        let actual = ErrorType::from_wire(Some(&name));
        prop_assert_eq!(&actual, &expected);
        let logged = if expected == ErrorType::Redacted { "<redacted>" } else { &name };
        prop_assert_eq!(actual.as_str(), logged);
    }

    #[test]
    fn a_decided_prefix_is_stable(
        mut prefix in prop_oneof![prop::collection::vec(any::<u8>(),0..256), Just(vec![b' ';MAX_HELD_BYTES]), Just(b"data: {}\n".to_vec())],
        suffix in prop::collection::vec(any::<u8>(),0..128)
    ) {
        let result=classify(&prefix);
        prefix.extend_from_slice(b"\ndata: No available sellers\n");
        prefix.extend(suffix);
        if result!=Prefix::NeedMore {prop_assert_eq!(classify(&prefix),result);}
    }
}
