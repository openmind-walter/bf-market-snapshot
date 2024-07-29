use bf_common_utils::retrieve_market_change::retrieve_market_change;
use bf_model::full_update::{transform_market_change, MarketChange};
mod config;

use axum::{
    extract::{Json, State},
    http::{
        header::ACCEPT, header::AUTHORIZATION, header::CONTENT_TYPE, HeaderValue, Method,
        StatusCode,
    },
    response::IntoResponse,
    routing::post,
    Router,
};

// use chrono::Duration;
use config::Config;
use dotenv::dotenv;
use futures::future::join_all;
use serde_json::{json, Value};

use redis::Client;
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, sync::Arc};
use tokio::sync::Mutex;
use tower_http::cors::AllowOrigin;
use tower_http::cors::CorsLayer;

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
    let conn = match data.redis_client.get_multiplexed_async_connection().await {
        Ok(conn) => Arc::new(Mutex::new(conn)),
        Err(_) => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "Failed to connect to Redis"})),
            ))
        }
    };

    let market_ids: Vec<&str> = payload.market_ids.split(',').collect();
    let cache_requests: Vec<_> = market_ids
        .iter()
        .map(|&market_id| {
            let conn = Arc::clone(&conn);
            let n_shards = data.env.n_shards;
            async move {
                let mut conn = conn.lock().await;
                retrieve_market_change(&mut *conn, &market_id, n_shards).await
            }
        })
        .collect();

    let cache_results = join_all(cache_requests).await;

    let results: Vec<Value> = cache_results
        .into_iter()
        .filter_map(|result| match result {
            Some(cache) => {
                let json_string = transform_market_change(&cache);
                serde_json::from_str(&json_string).ok()
            }
            None => None,
        })
        .collect();

    Ok((StatusCode::OK, Json(results)))
}

async fn market_status(
    State(data): State<Arc<AppState>>,
    Json(payload): Json<SnapshotRequest>,
) -> Result<impl IntoResponse, (StatusCode, Json<serde_json::Value>)> {
    let conn = match data.redis_client.get_multiplexed_async_connection().await {
        Ok(conn) => Arc::new(Mutex::new(conn)),
        Err(_) => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "Failed to connect to Redis"})),
            ))
        }
    };

    let market_ids: Vec<&str> = payload.market_ids.split(',').collect();
    let cache_requests: Vec<_> = market_ids
        .iter()
        .map(|&market_id| {
            let conn = Arc::clone(&conn);
            let n_shards = data.env.n_shards;
            async move {
                let mut conn = conn.lock().await;
                match retrieve_market_change(&mut *conn, &market_id, n_shards).await {
                    Some(mc) => match serde_json::to_value::<MarketChange>(mc) {
                        Ok(value) => Ok(value),
                        Err(_) => Err(json!({"error": "Failed to serialize market change"})),
                    },
                    None => {
                        let msg =
                            format!("[bf-market-snapshot] market_id {} not found", &market_id);
                        Err(json!({"error": msg}))
                    }
                }
            }
        })
        .collect();

    let results = join_all(cache_requests).await;

    let successful_results: Vec<_> = results
        .into_iter()
        .filter_map(|result| match result {
            Ok(value) => Some(value),
            Err(err) => {
                eprintln!("Error processing request: {:?}", err);
                None
            }
        })
        .collect();

    Ok((StatusCode::OK, Json(successful_results)))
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

    let allowed_origins = config
        .allowed_origins
        .split(',')
        .map(|origin| origin.trim().parse::<HeaderValue>().unwrap())
        .collect::<Vec<_>>();

    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(allowed_origins))
        .allow_credentials(true) // Allow credentials
        .allow_methods([Method::GET, Method::POST])
        .allow_headers([AUTHORIZATION, ACCEPT, CONTENT_TYPE]);

    let app = Router::new()
        .route("/snapshot", post(handle_snapshot))
        .route("/market_status", post(market_status))
        .layer(cors)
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
     -d '{"market_ids":"bf_1.231090484,bf_1.231192953,bf_1.231092879,1.231172847"}' \
     https://scratch-feed-rust.aggregator.club/snapshot

curl -X POST \
     -H "Content-Type: application/json" \
     -d '{"market_ids":"bf_1.231090484,bf_1.231192953,bf_1.231092879,bf_1.231172847"}' \
     http://localhost:8080/snapshot

curl -X POST \
     -H "Content-Type: application/json" \
     -d '{"market_ids":"bf_1.231057946,bf_1.231109797"}' \
     http://localhost:8080/snapshot


    curl  -H "Content-Type: application/json" http://localhost:8080/status

    bf_1.231192953

    curl -X POST \
     -H "Content-Type: application/json" \
     -d '{"market_ids":"bf_1.231090484,bf_1.231192953,bf_1.231092879"}' \
     http://localhost:8080/market_status

     */
