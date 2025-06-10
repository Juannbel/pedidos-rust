mod gateway;

use gateway::Gateway;

use common::config::Config;

#[actix_rt::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        eprintln!("Uso: cargo run -- <config_path>");
        std::process::exit(1);
    }

    let config_path = args[1].clone();
    if !std::path::Path::new(&config_path).exists() {
        eprintln!("El archivo de configuración no existe: {}", config_path);
        std::process::exit(1);
    }

    let config = Config::load_from(config_path).expect("");

    if let Err(e) = Gateway::new(0, config).await {
        println!("Error: {}", e);
        std::process::exit(1);
    }

    println!("Hello, world. Starting gateway");

    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for event");
}
