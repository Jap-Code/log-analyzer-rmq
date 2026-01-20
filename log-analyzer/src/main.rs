use tracing::info;
use futures_util::StreamExt;
use lapin::{
    options::*, types::FieldTable, ConnectionProperties, Connection,
};
use serde::{Serialize, Deserialize};

#[derive(Debug, PartialEq)]
enum LogLevel {
    Info,
    Warn,
    Error,
    Critical,
}

#[derive(Debug, Serialize, Deserialize)]
struct RawLog {
    log: String,
    pod: String,
    namespace: String,
    container: String,
}

impl RawLog {
    fn level_detector(&self) -> LogLevel {
        match self.log {
            _ if self.log.contains("FATAL") => LogLevel::Critical,
            _ if self.log.contains("ERROR")  => LogLevel::Error,
            _ if self.log.contains("WARN")  => LogLevel::Warn,
            _ => LogLevel::Info,
        }
    }
}

struct AnalyzedLog {

}


#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    info!("Startup log analyser..");

    let addr = String::from("amqp://127.0.0.1:5672");
    let conn = Connection::connect(
        &addr,
        ConnectionProperties::default()
    )
    .await?;
    info!("Connection established!");

    let log_channel = conn.create_channel().await?;
    let log_queue = log_channel
        .queue_declare(
            "log_stream",
            QueueDeclareOptions::default(),
            FieldTable::default(),
        )
        .await?;

    let mut consumer = log_channel
        .basic_consume(
            "log_stream", 
            "log_analyser",
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;

    while let Some(delivery_result) = consumer.next().await {
        
        let delivery = delivery_result?;
        let raw_log: RawLog = serde_json::from_slice(&delivery.data)?;
        info!("Log: {:#?}", &raw_log);

        info!("{:?}", raw_log.level_detector());

        delivery.ack(BasicAckOptions::default()).await?;


    };
    Ok(())
}