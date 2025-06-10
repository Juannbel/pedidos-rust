use crate::actor_identifier::{ActorIdentifier, ActorType};
use serde::{Deserialize, Deserializer, Serialize, de};
use std::collections::HashMap;
use std::error::Error;
use std::fs;
use std::net::SocketAddr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position(pub i32, pub i32);

impl Position {
    pub fn distance_to(self, other: Position) -> i32 {
        (self.0 - other.0).abs() + (self.1 - other.1).abs()
    }
}

#[derive(Debug, Clone)]
pub struct ActorInfo {
    pub address: SocketAddr,
    pub position: Position,
}

#[derive(Debug)]
pub struct Config {
    pub restaurants_info: HashMap<usize, ActorInfo>,
    pub customers_info: HashMap<usize, ActorInfo>,
    pub riders_info: HashMap<usize, ActorInfo>,
    pub gateway_info: (usize, SocketAddr),
}

impl Config {
    pub fn load_from(config_path: String) -> Result<Config, Box<dyn Error>> {
        let raw_config = fs::read_to_string(&config_path)
            .map_err(|e| format!("Error reading config file {}: {}", config_path, e))?;

        let config: Config = serde_json::from_str(&raw_config)
            .map_err(|e| format!("Error parsing config: {}", e))?;

        Ok(config)
    }

    pub fn get_addr_for(&self, identifier: &ActorIdentifier) -> Option<SocketAddr> {
        match identifier.actor_type {
            ActorType::Restaurant => Some(self.restaurants_info.get(&identifier.id)?.address),
            ActorType::Customer => Some(self.customers_info.get(&identifier.id)?.address),
            ActorType::Rider => Some(self.riders_info.get(&identifier.id)?.address),
            ActorType::Gateway => Some(self.gateway_info.1),
        }
    }

    pub fn get_info_for(&self, identifier: &ActorIdentifier) -> Option<ActorInfo> {
        let info = match identifier.actor_type {
            ActorType::Restaurant => Some(self.restaurants_info.get(&identifier.id)?),
            ActorType::Customer => Some(self.customers_info.get(&identifier.id)?),
            ActorType::Rider => Some(self.riders_info.get(&identifier.id)?),
            ActorType::Gateway => None,
        }?;

        info.clone().into()
    }
    
    pub fn get_restaurants_ids(&self) -> Vec<usize> {
        self.restaurants_info.keys().cloned().collect()
    }

    pub fn get_customers_ids(&self) -> Vec<usize> {
        self.customers_info.keys().cloned().collect()
    }

    pub fn get_riders_ids(&self) -> Vec<usize> {
        self.riders_info.keys().cloned().collect()
    }
}

#[derive(Deserialize)]
struct RawActor {
    id: usize,
    addr: String,
    x: Option<i32>,
    y: Option<i32>,
}

#[derive(Deserialize)]
struct RawConfig {
    customers: Vec<RawActor>,
    restaurants: Vec<RawActor>,
    riders: Vec<RawActor>,
    gateway: RawActor,
}

impl<'de> Deserialize<'de> for Config {
    fn deserialize<D>(deserializer: D) -> Result<Config, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawConfig::deserialize(deserializer)
            .map_err(|_| de::Error::custom("Cannot deserialize config"))?;

        let gateway_addr = raw.gateway.addr.parse::<SocketAddr>().map_err(|_| {
            de::Error::custom(format!("Gateway addr {} is not valid", raw.gateway.addr))
        })?;

        Ok(Config {
            customers_info: to_map(raw.customers)?,
            restaurants_info: to_map(raw.restaurants)?,
            riders_info: to_map(raw.riders)?,
            gateway_info: (raw.gateway.id, gateway_addr),
        })
    }
}

fn to_map<E: de::Error>(list: Vec<RawActor>) -> Result<HashMap<usize, ActorInfo>, E> {
    list.into_iter()
        .map(|a| {
            let addr = a
                .addr
                .parse()
                .map_err(|_| de::Error::custom(format!("Addr {} is not valid", a.addr)))?;
            let x = a.x.ok_or_else(|| de::Error::missing_field("x"))?;
            let y = a.y.ok_or_else(|| de::Error::missing_field("y"))?;
            Ok((
                a.id,
                ActorInfo {
                    address: addr,
                    position: Position(x, y),
                },
            ))
        })
        .collect()
}
