mod customer;
use customer::Customer;

use common::config::Config;

#[actix_rt::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();

    let id = if args.len() > 2 {
        args[1].parse::<usize>().expect("El ID debe ser un número")
    } else {
        eprintln!("Uso: cargo run -- <id>");
        std::process::exit(1);
    };

    let config_path = args[2].parse::<String>().expect("El ID debe ser un número");

    let config = Config::load_from(config_path).expect("");

    println!("Hello, world. Starting customer");
    if let Err(e) = Customer::new(id, config).await {
        println!("Error: {}", e);
        return;
    }

    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for event");
}
