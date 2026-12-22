//! Topic naming: `tenant/namespace/topic` and hash→bundle ownership routing.

use om_metadata::{bundle_id_for_topic_version, BundleMapVersion};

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

    /// Namespace id used for ownership, policy, and quota: `tenant/ns`.
    pub fn ns_id(&self) -> String {
        om_metadata::ns_id(&self.tenant, &self.namespace)
    }

    /// Purpose: Ownership bundle id for this topic under a fixed namespace bundle count.
    ///
    /// Steps: delegate to [`om_metadata::bundle_id_for_topic_version`] with the FQ name,
    /// `num_bundles`, and mapping `version` (design/05 v1 hash vs v2 logical+stride).
    pub fn bundle_id(&self, num_bundles: u32, version: BundleMapVersion) -> String {
        bundle_id_for_topic_version(
            &self.tenant,
            &self.namespace,
            &self.topic,
            num_bundles,
            version,
        )
    }
}
