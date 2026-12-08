//! Topic naming: `tenant/namespace/topic` and the single-bundle id used today.

use crate::keys::topic;

/// Fully-qualified topic identity used for ownership, index, and wire frames.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TopicName {
    pub tenant: String,
    pub namespace: String,
    pub topic: String,
}

impl TopicName {
    /// Parse failure message when the string is not `tenant/namespace/topic`.
    pub const PARSE_ERR: &str = "topic must be tenant/namespace/topic";

    /// Purpose: Parse `tenant/namespace/topic`; rejects empty segments or wrong arity.
    ///
    /// Steps:
    /// 1. Split on `/` and require exactly three non-empty segments.
    /// 2. On failure return a static error string for callers to wrap.
    /// 3. On success build [`TopicName`] from tenant, namespace, and topic.
    pub fn parse(s: &str) -> Result<Self, String> {
        let parts: Vec<_> = s.split('/').collect();
        if parts.len() != 3 || parts.iter().any(|p| p.is_empty()) {
            return Err(Self::PARSE_ERR.into());
        }
        Ok(Self {
            tenant: parts[0].into(),
            namespace: parts[1].into(),
            topic: parts[2].into(),
        })
    }

    /// Canonical `tenant/namespace/topic` string form.
    ///
    /// Steps: join tenant, namespace, and topic with `/`.
    pub fn as_str(&self) -> String {
        format!("{}/{}/{}", self.tenant, self.namespace, self.topic)
    }

    /// Bundle key for ownership lease (full hash range until multi-bundle lands).
    ///
    /// Steps: return the static single-bundle id `00000000-ffffffff`.
    pub fn bundle_id(&self) -> &'static str {
        topic::FULL_RANGE_BUNDLE
    }
}
