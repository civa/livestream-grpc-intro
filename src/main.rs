use base64::{Engine, prelude::BASE64_STANDARD};
use borsh::BorshDeserialize;
use crossbeam::queue::ArrayQueue;
use dotenvy::dotenv;
use futures::StreamExt;
use solana_sdk::{pubkey::Pubkey, signature::Signature};
use std::{collections::HashMap, sync::Arc, time::Duration};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient, ReconnectConfig};
use yellowstone_grpc_proto::geyser::{
    SubscribeRequest, SubscribeRequestFilterBlocksMeta, SubscribeRequestFilterSlots,
    SubscribeRequestFilterTransactions, SubscribeUpdateAccount, SubscribeUpdateTransaction,
    subscribe_update::UpdateOneof,
};

#[tokio::main]
async fn main() {
    let _ = dotenv();
    let _ = rustls::crypto::ring::default_provider()
        .install_default()
        .ok();

    let queue = Arc::new(ArrayQueue::new(10000));

    let grpc_url = std::env::var("GRPC_URL").unwrap();
    let grpc_token = std::env::var("GRPC_TOKEN").unwrap();

    let mut client = GeyserGrpcClient::build_from_shared(grpc_url)
        .unwrap()
        .x_token(Some(grpc_token))
        .unwrap()
        .set_reconnect_config(ReconnectConfig::default())
        .connect_timeout(Duration::from_secs(10))
        .tls_config(ClientTlsConfig::new().with_native_roots())
        .unwrap()
        .connect()
        .await
        .unwrap();

    let mut slot_subscription_request = HashMap::new();
    slot_subscription_request.insert("slot".to_string(), SubscribeRequestFilterSlots::default());

    let mut transaction_subscription_request = HashMap::new();
    // 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P
    transaction_subscription_request.insert(
        "pumpfun".to_string(),
        SubscribeRequestFilterTransactions {
            account_include: vec!["6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P".to_string()],
            ..Default::default()
        },
    );

    let subscription = SubscribeRequest {
        slots: slot_subscription_request,
        transactions: transaction_subscription_request,
        ..Default::default()
    };

    let (mut sub, mut stream) = client
        .subscribe_with_request(Some(subscription))
        .await
        .unwrap();

    tokio::spawn(handle_transaction(queue.clone()));

    while let Some(Ok(update)) = stream.next().await {
        match update.update_oneof {
            None => (),
            Some(x) => match x {
                UpdateOneof::Slot(x) => {
                    println!("{}", x.slot);
                }
                UpdateOneof::Transaction(x) => {
                    let _ = queue.push(x);
                }
                _ => continue,
            },
        }
    }
}

async fn handle_transaction(queue: Arc<ArrayQueue<SubscribeUpdateTransaction>>) {
    loop {
        let something = queue.pop();
        match something {
            Some(x) => {
                let transaction = x.transaction.unwrap();
                let signature = transaction.signature;
                let signature: &[u8; 64] = signature.as_array().unwrap();
                let signature = Signature::from(*signature);

                let meta = transaction.meta.unwrap();

                let transaction_m = transaction.transaction.unwrap();
                let messages = transaction_m.message.unwrap();

                let accounts = messages
                    .account_keys
                    .iter()
                    .chain(meta.loaded_writable_addresses.iter())
                    .chain(meta.loaded_readonly_addresses.iter())
                    .map(|x| Pubkey::try_from_slice(x).unwrap())
                    .collect::<Vec<Pubkey>>();

                let instruction = meta.inner_instructions;

                for ix in instruction {}

                println!("Transaction signature: {}", signature.to_string());
                let logs = meta.log_messages;

                for log in logs {
                    while let Some(log) = log.strip_prefix("Program data: ") {
                        let decoded = BASE64_STANDARD.decode(log).unwrap();
                        let discriminator = &decoded[..8];
                        let mut data = &decoded[8..];

                        match discriminator {
                            &[189, 219, 127, 211, 78, 230, 97, 238] => {
                                let decoded_data = PumpFunTrade::deserialize(&mut data).unwrap();
                                println!(
                                    "Mint: {},
                            ",
                                    decoded_data.mint,
                                    // decoded_data.token_amount
                                );
                            }
                            _ => (),
                        }
                    }
                }
            }
            None => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

#[derive(BorshDeserialize)]
pub struct PumpFunTrade {
    mint: Pubkey,
}
