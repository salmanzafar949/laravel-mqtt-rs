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

    if topic.contains(['+', '#']) {
        return Err(Error::msg(format!(
            "the MQTT topic `{}` can't contain the wildcards + or # when publishing",
            shorten(topic)
        )));
    }

    if let Some(character) = forbidden_character(topic) {
        return Err(Error::msg(format!(
            "the MQTT topic `{}` contains U+{:04X}, which brokers reject",
            shorten(topic),
            u32::from(character)
        )));
    }

    Ok(())
}

/// A character MQTT forbids (NUL) or brokers reject: control characters and noncharacters.
fn forbidden_character(text: &str) -> Option<char> {
    text.chars().find(|&c| {
        c.is_control()
            || ('\u{fdd0}'..='\u{fdef}').contains(&c)
            || (u32::from(c) & 0xfffe) == 0xfffe
    })
}

/// `text` for an error message: control characters escaped (they'd act on the terminal), and
/// cut to 100 characters.
pub(crate) fn shorten(text: &str) -> String {
    let (text, cut) = match text.char_indices().nth(100) {
        Some((end, _)) => (&text[..end], "…"),
        None => (text, ""),
    };

    let escaped: String = text
        .chars()
        .map(|c| {
            if c.is_control() {
                c.escape_default().to_string()
            } else {
                c.to_string()
            }
        })
        .collect();

    format!("{escaped}{cut}")
}

/// Check a topic filter to subscribe to. `+` must fill a whole level and `#` must be the last
/// level. Shared subscriptions (`$share/<group>/<filter>`) are allowed.
pub(crate) fn validate_filter(filter: &str) -> Result<()> {
    let invalid = |reason: &str| {
        Err(Error::msg(format!(
            "invalid MQTT topic filter `{}`: {reason}",
            shorten(filter)
        )))
    };

    if filter.is_empty() {
        return invalid("it's empty");
    }

    if filter.len() > MAX_TOPIC_BYTES {
        return invalid("it's longer than 65,535 bytes");
    }

    if let Some(character) = forbidden_character(filter) {
        return invalid(&format!(
            "it contains U+{:04X}, which brokers reject",
            u32::from(character)
        ));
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
            "a/\u{1}",
            "a/\u{7f}",
            "a/\u{fffe}",
            "a/\0",
        ] {
            assert!(
                validate_filter(invalid).is_err(),
                "`{invalid}` should be invalid"
            );
        }
    }

    #[test]
    fn control_characters_and_noncharacters_are_rejected() {
        for invalid in ["a\0b", "a\u{1}", "a\u{9f}", "a\u{fdd0}", "a\u{1ffff}"] {
            assert!(
                validate_topic(invalid).is_err(),
                "{invalid:?} should be invalid"
            );
        }
        assert!(validate_topic("caf\u{e9}/\u{1f600}").is_ok());
    }

    #[test]
    fn control_characters_are_escaped_in_errors() {
        let error = validate_filter("a/\u{1b}[31mred").unwrap_err().to_string();

        assert!(!error.contains('\u{1b}'), "{error:?}");
        assert!(error.contains("\\u{1b}"), "{error:?}");
    }

    #[test]
    fn long_filters_are_shortened_in_errors() {
        let error = validate_filter(&format!("{}#/a", "a".repeat(70_000)))
            .unwrap_err()
            .to_string();

        assert!(error.len() < 300, "{} bytes", error.len());
    }
}
