//! Topic and topic-filter validation, shared by publishing, subscribing and the fake.

use laravel::{Error, Result};

/// The longest topic MQTT can carry: a UTF-8 string with a 16-bit length.
const MAX_TOPIC_BYTES: usize = 65_535;

/// Check a topic to publish to: non-empty, at most 65,535 bytes, no wildcards and no NUL.
pub(crate) fn validate_topic(topic: &str) -> Result<()> {
    if topic.is_empty() {
        return Err(Error::msg("an MQTT topic can't be empty"));
    }

    if topic.len() > MAX_TOPIC_BYTES {
        return Err(Error::msg("an MQTT topic can be at most 65,535 bytes long"));
    }

    if topic.contains(['+', '#', '\0']) {
        return Err(Error::msg(format!(
            "the MQTT topic `{topic}` can't contain the wildcards + or # when publishing"
        )));
    }

    Ok(())
}

/// Check a topic filter to subscribe to. `+` must fill a whole level and `#` must be the last
/// level. Shared subscriptions (`$share/<group>/<filter>`) are allowed.
pub(crate) fn validate_filter(filter: &str) -> Result<()> {
    let invalid = |reason: &str| {
        Err(Error::msg(format!(
            "invalid MQTT topic filter `{filter}`: {reason}"
        )))
    };

    if filter.is_empty() {
        return invalid("it's empty");
    }

    if filter.len() > MAX_TOPIC_BYTES || filter.contains('\0') {
        return invalid("it's too long or contains a NUL character");
    }

    let filter = match filter.strip_prefix("$share/") {
        Some(rest) => match rest.split_once('/') {
            Some((group, inner))
                if !group.is_empty() && !group.contains(['+', '#']) && !inner.is_empty() =>
            {
                inner
            }
            _ => return invalid("a shared subscription looks like `$share/<group>/<filter>`"),
        },
        None => filter,
    };

    let levels: Vec<&str> = filter.split('/').collect();

    for (index, level) in levels.iter().enumerate() {
        let wildcard = level.contains(['+', '#']);
        let whole_plus = *level == "+";
        let final_hash = *level == "#" && index == levels.len() - 1;

        if wildcard && !whole_plus && !final_hash {
            return invalid("`+` must fill a whole level and `#` must be the last level");
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_topics() {
        assert!(validate_topic("sensors/1/temp").is_ok());
        assert!(validate_topic("").is_err());
        assert!(validate_topic("sensors/+").is_err());
        assert!(validate_topic("sensors/#").is_err());
        assert!(validate_topic(&"a".repeat(65_535)).is_ok());
        assert!(validate_topic(&"a".repeat(65_536)).is_err());
    }

    #[test]
    fn filters() {
        for valid in [
            "#",
            "+",
            "a/+/b",
            "a/#",
            "+/+",
            "$share/workers/sensors/#",
            "$SYS/#",
        ] {
            assert!(validate_filter(valid).is_ok(), "`{valid}` should be valid");
        }

        for invalid in [
            "",
            "a/#/b",
            "a/b#",
            "a/+b",
            "#/a",
            "$share//a",
            "$share/g",
            "$share/g+/a",
        ] {
            assert!(
                validate_filter(invalid).is_err(),
                "`{invalid}` should be invalid"
            );
        }
    }
}
