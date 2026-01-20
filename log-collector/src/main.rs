use serde::{Serialize, Deserialize};
use tracing::info;
use lapin::{
    options::*, types::FieldTable, BasicProperties, Connection, 
    ConnectionProperties, 
};

#[derive(Debug, Serialize, Deserialize)]
struct RawLog {
    log: String,
    pod: String, 
    namespace: String,
    container: String,
}


#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let log = RawLog {
        log: "2026-01-20 14:10:05 [FATAL] main.rs:12 - OutOfMemory: Killed process 123 (worker)".to_string(),
        pod: "api-98208".to_string(),
        namespace: "backend".to_string(),
        container: "api".to_string(),
    };

    let payload = serde_json::to_vec(&log)?;

    info!("Startup..");
    let addr = String::from("amqp://127.0.0.1:5672");
    let conn = Connection::connect(&addr, ConnectionProperties::default()).await?;
    info!("Connection established!");

    let log_channel = conn.create_channel().await?;
    let log_queue = log_channel 
        .queue_declare(
            "log_stream",
            QueueDeclareOptions::default(),
            FieldTable::default(),
        )
        .await?;
    info!(?log_queue, "Declared queue!");

    
    loop {
        log_channel
            .basic_publish(
                "",
                "log_stream",
                BasicPublishOptions::default(),
                &payload,
                BasicProperties::default(),
            )
            .await?;
    }

    Ok(())

}