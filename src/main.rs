use bf_common_utils::retrieve_market_cache::retrieve_market_cache;
use bf_model::full_update::transform_market_cache;
mod config;

use axum::{
    extract::{Json, State},
    http::StatusCode,
    response::IntoResponse,
    routing::post,
    Router,
};

// use chrono::Duration;
use config::Config;
use dotenv::dotenv;
use futures::future::join_all;
use serde_json::Value;

use redis::Client;
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, sync::Arc};
use tokio::sync::Mutex;

#[derive(Serialize, Deserialize, Debug)]
struct SnapshotRequest {
    market_ids: String,
}

#[derive(Serialize, Debug)]
pub struct ErrorResponse {
    error: String,
}

pub struct AppState {
    redis_client: redis::Client,
    env: Config,
}

async fn handle_snapshot(
    State(data): State<Arc<AppState>>,
    Json(payload): Json<SnapshotRequest>,
) -> Result<impl IntoResponse, (StatusCode, Json<serde_json::Value>)> {
    let conn = data
        .redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let conn = Arc::new(Mutex::new(conn));

    let market_ids: Vec<&str> = payload.market_ids.split(',').collect();
    let cache_requests: Vec<_> = market_ids
        .iter()
        .map(|&market_id| {
            let conn = conn.clone();
            // let ref_id = format!("bf_{}", market_id);

            let ref_id = market_id;
            let n_shards = data.env.n_shards;
            async move {
                let mut conn = conn.lock().await;
                retrieve_market_cache(&mut *conn, &ref_id, n_shards).await
            }
        })
        .collect();

    let cache_results = join_all(cache_requests).await;

    let results: Vec<Value> = cache_results
        .into_iter()
        .filter_map(|result| {
            // Handle Option<MarketCache>
            match result {
                Some(cache) => {
                    // Transform cache to JSON string and then parse it to serde_json::Value
                    let json_string = transform_market_cache(&cache);
                    serde_json::from_str(&json_string).ok()
                }
                None => None, // Handle missing cache
            }
        })
        .collect();

    Ok((StatusCode::OK, Json(results)))
}

#[tokio::main]
async fn main() {
    dotenv().ok();

    let config = Config::init();
    println!("Config {:?}", config);

    let redis_client = match Client::open(config.redis_url.to_owned()) {
        Ok(client) => {
            println!("✅Connection to the redis is successful!");
            client
        }
        Err(e) => {
            println!(
                "🔥 Error connecting to Redis refresh_token not suppported: {}",
                e
            );
            std::process::exit(1);
        }
    };

    let app_state = Arc::new(AppState {
        env: config.clone(),
        redis_client,
    });

    let app = Router::new()
        .route("/snapshot", post(handle_snapshot))
        .with_state(app_state);

    let ip_address = "0.0.0.0";
    let port = "8080";

    let addr: SocketAddr = format!("{}:{}", ip_address, port)
        .parse()
        .expect("Invalid address format");

    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    // tracing::debug!("listening on {:?}", listener);
    println!("🚀 Server {}", addr);
    axum::serve(listener, app).await.unwrap()
}

/*

curl -X POST \
     -H "Content-Type: application/json" \
     -d '{"market_ids":"bf_1.231044714,bf_1.231050208"}' \
     http://localhost:8080/snapshot

     */
