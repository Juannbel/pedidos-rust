use env_logger;
use env_logger::Builder;
use std::io::Write;

fn level_color(level: log::Level) -> &'static str {
    match level {
        log::Level::Error => "91",
        log::Level::Info => "92",
        log::Level::Debug => "94",
        log::Level::Warn => "93",
        _ => "0",
    }
}

pub fn init_logger() {
    Builder::from_default_env()
        .format(|buf, record| {
            writeln!(
                buf,
                "[\x1b[{}m{}\x1b[0m] {}",
                level_color(record.level()),
                record.level(),
                record.args()
            )
        })
        .init();
}
