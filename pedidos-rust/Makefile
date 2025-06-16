.PHONY: customer restaurant rider gateway

customer:
	INPUT=1 RUST_LOG=info cargo run --bin customer $(id) config.json

restaurant:
	RUST_LOG=info cargo run --bin restaurant $(id) config.json

rider:
	INPUT=1 RUST_LOG=info cargo run --bin rider $(id) config.json

gateway:
	INPUT=1 RUST_LOG=info cargo run --bin gateway config.json