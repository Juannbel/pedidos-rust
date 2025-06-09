mod customer;

use customer::Customer;

use common::config::Config;

#[actix_rt::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        eprintln!("Uso: cargo run -- <id> <config_path>");
        std::process::exit(1);
    }

    let id = args[1].parse::<usize>().unwrap_or_else(|_| {
        eprintln!("El ID debe ser un número");
        eprintln!("Uso: cargo run -- <id> <config_path>");
        std::process::exit(1);
    });

    let config_path = args[2].clone();
    if !std::path::Path::new(&config_path).exists() {
        eprintln!("El archivo de configuración no existe: {}", config_path);
        std::process::exit(1);
    }

    let config = Config::load_from(config_path).expect("");

    if let Err(e) = Customer::new(id, config).await {
        println!("Error: {}", e);
        std::process::exit(1);
    }

    println!("Hello, world. Starting customer {}", id);

    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for event");
}
