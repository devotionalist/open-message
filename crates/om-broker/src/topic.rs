#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TopicName {
    pub tenant: String,
    pub namespace: String,
    pub topic: String,
}

impl TopicName {
    pub fn parse(s: &str) -> Result<Self, String> {
        let parts: Vec<_> = s.split('/').collect();
        if parts.len() != 3 || parts.iter().any(|p| p.is_empty()) {
            return Err("topic must be tenant/namespace/topic".into());
        }
        Ok(Self {
            tenant: parts[0].into(),
            namespace: parts[1].into(),
            topic: parts[2].into(),
        })
    }

    pub fn as_str(&self) -> String {
        format!("{}/{}/{}", self.tenant, self.namespace, self.topic)
    }

    pub fn bundle_id(&self) -> &'static str {
        "00000000-ffffffff"
    }
}