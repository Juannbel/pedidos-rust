.PHONY: customer restaurant rider gateway

customer:
	INPUT=1 RUST_LOG=info cargo run --bin customer $(id) config.json

restaurant:
	RUST_LOG=info cargo run --bin restaurant $(id) config.json

rider:
	RUST_LOG=info cargo run --bin rider $(id) config.json

gateway:
	RUST_LOG=info cargo run --bin gateway config.json