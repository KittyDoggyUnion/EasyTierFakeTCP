//! Direct-connection preferences. Protocol names refer to EasyTier tunnel
//! types, not to the IP headers of an application or a wrapped transport.
use crate::proto::common::DirectRules;
use std::collections::HashSet;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum DirectMode {
    #[default]
    Auto,
    Prefer(&'static str),
    Only(&'static str),
}

impl DirectMode {
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        Ok(match value {
            "prefer_udp" => Self::Prefer("udp"),
            "prefer_tcp" => Self::Prefer("tcp"),
            "prefer_faketcp" => Self::Prefer("faketcp"),
            "only_udp" => Self::Only("udp"),
            "only_tcp" => Self::Only("tcp"),
            "only_faketcp" => Self::Only("faketcp"),
            _ => anyhow::bail!("unknown direct connection mode {value:?}"),
        })
    }

    pub fn target(self) -> Option<&'static str> {
        match self {
            Self::Auto => None,
            Self::Prefer(name) | Self::Only(name) => Some(name),
        }
    }

    pub fn required_protocol(self) -> Option<&'static str> {
        match self {
            Self::Only(name) => Some(name),
            _ => None,
        }
    }

    pub fn permits(self, kind: Option<&str>) -> bool {
        !matches!(self, Self::Only(required) if Some(required) != kind)
    }
}

pub fn validate_rules(config: &DirectRules, instance: Uuid) -> anyhow::Result<()> {
    let me = config
        .member_id
        .as_deref()
        .map(Uuid::parse_str)
        .transpose()?
        .unwrap_or(instance);
    anyhow::ensure!(
        !me.is_nil(),
        "the local instance or member needs a stable ID"
    );
    let mut seen = HashSet::new();
    for rule in &config.rules {
        let target = Uuid::parse_str(&rule.target)?;
        anyhow::ensure!(
            target != me && !target.is_nil(),
            "invalid direct peer target"
        );
        anyhow::ensure!(seen.insert(target), "duplicate direct peer target {target}");
        DirectMode::parse(&rule.mode)?;
    }
    Ok(())
}
