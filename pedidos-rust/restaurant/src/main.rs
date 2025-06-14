mod restaurant;
mod test;

use common::config::Config;
use common::logger::init_logger;
use log::error;
use log::info;
use restaurant::Restaurant;

#[actix_rt::main]
async fn main() {
    init_logger();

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

    if let Err(e) = Restaurant::new(id, config).await {
        error!("{}", e);
        return;
    }

    info!("El restaurante {} enciende sus hornallas :D", id);

    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for event");
}
