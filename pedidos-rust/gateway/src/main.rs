mod gateway;

use common::config::Config;
use common::logger;
use gateway::Gateway;
use log::{error, info};

#[actix_rt::main]
async fn main() {
    logger::init_logger();
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        error!("Uso: cargo run -- <config_path>");
        std::process::exit(1);
    }

    let config_path = args[1].clone();
    if !std::path::Path::new(&config_path).exists() {
        error!("El archivo de configuración no existe: {}", config_path);
        std::process::exit(1);
    }

    let config = Config::load_from(config_path).expect("");

    if let Err(e) = Gateway::new(0, config).await {
        error!("{}", e);
        std::process::exit(1);
    }

    info!("Arranca el gateway a cobrar. Cachin Cachin");

    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for event");
}
