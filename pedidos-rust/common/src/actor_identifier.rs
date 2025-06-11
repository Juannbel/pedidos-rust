use serde::{Deserialize, Serialize};
use std::fmt::Display;
use std::str::FromStr;

#[derive(Clone, PartialEq, Debug, Deserialize, Serialize, Copy, Hash, Eq)]
pub enum ActorType {
    Restaurant,
    Customer,
    Rider,
    Gateway,
}

impl ActorType {
    fn try_from(value: u8) -> Result<Self, String> {
        match value {
            0 => Ok(ActorType::Restaurant),
            1 => Ok(ActorType::Customer),
            2 => Ok(ActorType::Rider),
            3 => Ok(ActorType::Gateway),
            _ => Err(format!("Invalid actor type: {}", value)),
        }
    }

    fn fmt_to_u8(&self) -> u8 {
        match self {
            ActorType::Restaurant => 0,
            ActorType::Customer => 1,
            ActorType::Rider => 2,
            ActorType::Gateway => 3,
        }
    }
}

#[derive(Deserialize, Serialize, Clone, Debug, Hash, Eq, PartialEq, Copy)]
pub struct ActorIdentifier {
    pub id: usize,
    pub actor_type: ActorType,
}

impl Display for ActorIdentifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let type_str = match self.actor_type {
            ActorType::Restaurant => "Restaurant",
            ActorType::Customer => "Customer",
            ActorType::Rider => "Rider",
            ActorType::Gateway => "Gateway",
        };

        write!(f, "{} {}", type_str, self.id)
    }
}

impl FromStr for ActorIdentifier {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts: Vec<&str> = s.split_whitespace().collect();
        if parts.len() != 2 {
            return Err("Invalid format, expected 'ActorType ID'".to_string());
        }

        let actor_type = match parts[0] {
            "Restaurant" => ActorType::Restaurant,
            "Customer" => ActorType::Customer,
            "Rider" => ActorType::Rider,
            "Gateway" => ActorType::Gateway,
            _ => return Err(format!("Invalid actor type: {}", parts[0])),
        };

        let id = parts[1]
            .parse::<usize>()
            .map_err(|_| format!("Invalid ID: {}", parts[1]))?;

        Ok(ActorIdentifier { id, actor_type })
    }
}

impl ActorIdentifier {
    pub fn new(id: usize, actor_type: ActorType) -> ActorIdentifier {
        ActorIdentifier { id, actor_type }
    }

    pub fn to_bytes(&self) -> [u8; 2] {
        let mut buf = [0u8; 2];
        buf[0] = self.id as u8;
        buf[1] = ActorType::fmt_to_u8(&self.actor_type);
        buf
    }

    pub fn from_bytes(buf: [u8; 2]) -> Result<Self, String> {
        let id = buf[0] as usize;
        let actor_type = ActorType::try_from(buf[1])?;
        Ok(Self { id, actor_type })
    }
}
