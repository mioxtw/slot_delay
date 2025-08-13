use anyhow::Result;
use std::time::{SystemTime, UNIX_EPOCH};
use std::collections::HashMap;
use yellowstone_grpc_proto::prelude::*;
use yellowstone_grpc_proto::prelude::geyser_client::GeyserClient;
use futures_util::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Endpoint;

#[tokio::main]
async fn main() -> Result<()> {
    let grpc_addr = "http://43.245.226.197:10000"; // Yellowstone gRPC server

    println!("Connecting to {grpc_addr}...");
    
    // 直接建立 gRPC 連線
    let endpoint = Endpoint::from_static(grpc_addr);
    let channel = endpoint.connect().await.expect("Failed to connect");
    let mut client = GeyserClient::new(channel);

    println!("Connected to {grpc_addr}, subscribing to blocks_meta…");

    // 訂閱 blocks_meta
    let mut blocks_meta = HashMap::new();
    blocks_meta.insert("client".to_string(), SubscribeRequestFilterBlocksMeta {});

    let request = SubscribeRequest {
        blocks_meta,
        ..Default::default()
    };

    // 建立單一請求的stream
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    tx.send(request).await.expect("send request");
    drop(tx); // 關閉sender，表示只有一個請求

    let request_stream = ReceiverStream::new(rx);

    let mut stream = client
        .subscribe(request_stream)
        .await
        .expect("subscribe")
        .into_inner();

    let mut my_latest_seen_slot: u64 = 0;

    while let Some(msg) = stream.next().await {
        if let Ok(msg) = msg {
            if let Some(subscribe_update::UpdateOneof::BlockMeta(meta)) = msg.update_oneof {
                let slot = meta.slot;
                let block_time = meta.block_time.map(|t| t.timestamp * 1000); // Unix秒→毫秒
                let now_ms = now_unix_millis();

                // 計算延遲
                let latency_ms = block_time
                    .map(|bt| now_ms.saturating_sub(bt as u128) as i128)
                    .unwrap_or(-1);

                // 計算落後 slot 數（假設使用 block_meta 的 slot 作為最新）
                if slot > my_latest_seen_slot {
                    my_latest_seen_slot = slot;
                }
                let slot_lag = meta
                    .parent_slot
                    .saturating_sub(my_latest_seen_slot);

                println!(
                    "slot={slot}  block_time={:?}  latency_ms={}  lag={}",
                    block_time, latency_ms, slot_lag
                );
            }
        }
    }

    Ok(())
}

fn now_unix_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
}