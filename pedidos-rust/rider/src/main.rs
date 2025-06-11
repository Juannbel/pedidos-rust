mod rider;
use common::logger;
use log::{error, info};
use rider::Rider;

use common::config::Config;

#[actix_rt::main]
async fn main() {
    logger::init_logger();

    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        error!("Uso: cargo run -- <id> <config_path>");
        std::process::exit(1);
    }

    let id = args[1].parse::<usize>().unwrap_or_else(|_| {
        error!("El ID debe ser un número. Uso: cargo run -- <id> <config_path>");
        std::process::exit(1);
    });

    let config_path = args[2].clone();
    if !std::path::Path::new(&config_path).exists() {
        error!("El archivo de configuración no existe: {}", config_path);
        std::process::exit(1);
    }

    let config = Config::load_from(config_path).expect("");

    if let Err(e) = Rider::new(id, config).await {
        error!("{}", e);
        return;
    }

    info!("El Rider {} comienza a pedalear!", id);

    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for event");
}
