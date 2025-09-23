use bf_common_utils::{
    retrieve_market_change::{retrieve_market_change_pooled},
    // retrieve_market_status::retrieve_market_status,
};
use bf_model::{
    full_update::{transform_market_change, MarketChange},
    market_status::MarketStatus,
};
mod config;
use tower_http::compression::CompressionLayer;
use deadpool_redis::{Config as RedisConfig, Pool, PoolConfig, Runtime};

use axum::{
    extract::{Json, State},
    http::{
        header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE},
        HeaderValue, Method, StatusCode,
    },
    response::IntoResponse,
    routing::{post},
    Router,
};

// use chrono::Duration;
use config::Config;
use dotenv::dotenv;
use futures::{future::join_all, stream, StreamExt};
use serde_json::{json, Value};

use redis::Client;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::Arc,
};
// use tokio::sync::Mutex;
use tower_http::cors::AllowOrigin;
use tower_http::cors::CorsLayer;

#[derive(Serialize, Deserialize, Debug)]
struct SnapshotRequest {
    market_ids: String,
    statuses: Option<String>,
    return_snapshot: Option<String>,
}

#[derive(Serialize, Debug)]
pub struct ErrorResponse {
    error: String,
}

pub struct AppState {
    // redis_client: redis::Client,
    env: Config,
    redis_be_pool: Pool,
}

async fn handle_snapshot(
    State(data): State<Arc<AppState>>,
    Json(payload): Json<SnapshotRequest>,
) -> Result<impl IntoResponse, (StatusCode, Json<serde_json::Value>)> {
    let market_ids: Vec<&str> = payload.market_ids.split(',').collect();
    let cache_requests: Vec<_> = market_ids
        .iter()
        .map(|&market_id| {
            // let conn = Arc::clone(&conn);
            let redis_pool = data.redis_be_pool.clone(); // Clone the pool to move into async block
            let n_shards = data.env.n_shards;
            async move {
                // Try to get a Redis connection
                let mut conn = match redis_pool.get().await {
                    Ok(c) => c,
                    Err(err) => {
                        eprintln!("❌ Redis connection failed: {err}");
                        std::process::exit(1); // Clean exit instead of panic
                    }
                };
                // let mut conn = conn.lock().await;
                retrieve_market_change_pooled(
                    &mut conn,
                    &market_id,
                    n_shards,
                )
                .await
            }
        })
        .collect();

    let cache_results = join_all(cache_requests).await;

    let results: Vec<Value> = cache_results
    .into_iter()
    .filter_map(|result| result.map(|cache| transform_market_change(&cache)))
    .collect();

    // let results: Vec<Value> = cache_results
    //     .into_iter()
    //     .filter_map(|result| match result {
    //         Some(cache) => {
    //             let json_string = transform_market_change(&cache);
    //             serde_json::from_str(&json_string).ok()
    //         }
    //         None => None,
    //     })
    //     .collect();

    Ok((StatusCode::OK, Json(results)))
}

async fn market_status(
    State(data): State<Arc<AppState>>, // Assume data has a Redis connection pool
    Json(payload): Json<SnapshotRequest>,
) -> Result<impl IntoResponse, (StatusCode, Json<serde_json::Value>)> {
    // Collect market_ids as Vec<String> to own the strings
    let all_market_ids: Vec<String> = payload
        .market_ids
        .split(',')
        .map(|s| s.to_string())
        .collect();

    let (mut non_bf_ids, bf_market_ids): (Vec<String>, Vec<String>) = all_market_ids
        .into_iter()
        .partition(|market_id| market_id.starts_with("sb_"));

    let n_shards = data.env.n_shards;

    // Process each market ID concurrently, with a connection from the pool
    let results: Vec<Result<String, ()>> = stream::iter(bf_market_ids)
        .map(|market_id| {
            let redis_pool = data.redis_be_pool.clone(); // Clone the pool to move into async block
            let market_id = market_id.clone();
            let n_shards = n_shards;

            async move {
                // Get a connection from the pool
                match redis_pool.get().await {
                    Ok(mut conn) => {
                        // Perform Redis operation
                        match retrieve_market_change_pooled(&mut conn, &market_id, n_shards).await {
                            Some(mc) => {
                                if let Some(md) = mc.market_definition {
                                    if md.status.to_value() >= MarketStatus::CLOSED as i32 {
                                        return Ok(market_id); // Market is closed or above
                                    }
                                }
                                Err(())
                            }
                            None => Ok(market_id), // Market not found but still return market_id
                        }
                    }
                    Err(err) => {
                        // Failed to get a Redis connection from the pool
                        println!("Redis Connection Error {:?}", err) ;
                        std::process::exit(1);
                        // Err(())
                    }
                }
            }
        })
        .buffer_unordered(data.env.n_shards) // Limit concurrency
        .collect()
        .await;

    // Filter and collect successful results
    let mut successful_results: Vec<String> = results
        .into_iter()
        .filter_map(|result| result.ok())
        .collect();

    successful_results.append(&mut non_bf_ids);
    Ok((StatusCode::OK, Json(successful_results)))
}

async fn fetch_status(
    State(data): State<Arc<AppState>>,
    Json(payload): Json<SnapshotRequest>,
) -> Result<impl IntoResponse, (StatusCode, Json<Value>)> {

    match data.clone().redis_be_pool.get().await {
        Ok(c) => c,
        Err(err) => {
            eprintln!("❌ Redis connection failed: {err}");
            std::process::exit(1);
        }
    };

    let market_ids: Vec<String> = payload.market_ids.split(',').map(String::from).collect();

    // Parse the optional `statuses` parameter into a HashSet<i32>
    let status_set: Option<HashSet<i32>> = payload.statuses.as_deref().map(|s| {
        s.split(',')
            .filter_map(|status| status.parse::<i32>().ok())
            .collect()
    });

    let snapshot: bool = match &payload.return_snapshot {
        Some(s) => {
            let lower_s = s.to_lowercase();
            lower_s == "y" || lower_s == "true"
        }
        None => false,
    };

    // Create cache requests to retrieve market changes
    let cache_requests: Vec<_> = market_ids
        .iter()
        .map(|market_id| {
            let n_shards = data.env.n_shards;
            let data_clone = data.clone();
                async move {
                    let market_id_ref = market_id.clone();
                    let redis_pool = data_clone.redis_be_pool.clone(); // Clone the pool to move into async block
                    let mut conn = match redis_pool.get().await {
                        Ok(c) => c,
                        Err(err) => {
                            eprintln!("❌ Redis connection failed: {err}");
                            std::process::exit(1); // Clean exit instead of panic
                        }
                    };
                    match retrieve_market_change_pooled(
                        &mut conn,
                        &market_id,
                        n_shards,
                    )
                    .await
                    {
                        Some(mc) => {
                            if let Some(ref md) = mc.market_definition {
                                let status = md.status.to_value();
                                Ok((market_id_ref, status, Some(mc))) // Pass the market change for later transformation
                            } else {
                                Err(())
                            }
                        }
                        None => Ok((market_id_ref, 0, None)),
                    }
                }
        })
        .collect();

    let results: Vec<Result<(String, i32, Option<MarketChange>), ()>> =
        join_all(cache_requests).await;

    // let results: Vec<Result<(String, i32, Option<MarketChange>), ()>> =
    //     join_all(cache_requests).await;

    // Create a HashMap to categorize market IDs by status
    let mut status_map: HashMap<i32, Vec<String>> = HashMap::new();
    let mut snapshot_map: HashMap<String, Value> = HashMap::new();

    for result in results {
        if let Ok((market_id, status, market_change)) = result {
            // If `statuses` is provided, only include market IDs with matching statuses
            if status_set
                .as_ref()
                .map_or(true, |set| set.contains(&status))
            {
                status_map
                    .entry(status)
                    .or_default()
                    .push(market_id.clone());
                // Only transform and store the market change if it's present
                if !snapshot {
                    continue;
                }
                if let Some(mc) = market_change {
                    let snapshot_value = transform_market_change(&mc);
                    snapshot_map.insert(market_id, snapshot_value);
                }
                // if let Some(mc) = market_change {
                //     let json_string = transform_market_change(&mc);
                //     let snapshot_value =
                //         serde_json::from_str::<Value>(&json_string).unwrap_or_else(|_| json!({}));
                //     snapshot_map.insert(market_id, snapshot_value);
                // }
            }
        }
    }
    let json_result = if snapshot {
        json!({
            "statuses": status_map,
            "snapshot": snapshot_map,
        })
    } else {
        json!({
            "statuses": status_map,
        })
    };

    Ok((StatusCode::OK, Json(json_result)))
}

#[tokio::main]
async fn main() {
    dotenv().ok();

    let config = Config::init();
    println!("Config {:?}", config);

    let _redis_client = match Client::open(config.redis_url.to_owned()) {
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

    // Create the Redis pool configuration
    let redis_cfg = RedisConfig {
        url: Some(config.clone().redis_url), // Update with your Redis URL
        pool: Some(PoolConfig {
            max_size: config.n_shards,
            ..Default::default()
        }),
        connection: None,
    };

    // Build the Redis pool
    let pool = redis_cfg.create_pool(Some(Runtime::Tokio1)).unwrap();

    let app_state = Arc::new(AppState {
        env: config.clone(),
        // redis_client,
        redis_be_pool: pool,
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
        /*
        FEED_URL=https://dev-feed-rust.bookiekit.net
        FEED_URL=http://localhost:8080
        curl -X POST -H "Content-Type: application/json" \
            -d '{"market_ids":"bf_1.231730633", "statuses": "1,2,3,4,5,6", "return_snapshot": "Y"}' \
            ${FEED_URL}/market/status
        */
        .route("/market/status", post(fetch_status))
        // curl -v -X POST -H "Content-Type: application/json" \
        //     -d '{"market_ids":"bf_1.231560956,bf_1.231603624,bf_1.231544042,bf_1.231579597,bf_1.231569314,bf_1.231611074,bf_1.231624362,bf_1.231513889,bf_1.231611167"}' \
        //     ${FEED_URL}/market/snapshot
        .route("/market/snapshot", post(handle_snapshot))
        // TODO: [Remove]
        .route("/snapshot", post(handle_snapshot))
        .route("/market_status", post(market_status))
        .route("/fetch_status", post(fetch_status))
        // TODO: [End Remove]
        .layer(cors)
        .layer(CompressionLayer::new())
        .with_state(app_state);

    let ip_address = "0.0.0.0";
    let port = "8080";

    let addr: SocketAddr = format!("{}:{}", ip_address, port)
        .parse()
        .expect("Invalid address format");

    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    // tracing::debug!("listening on {:?}", listener);
    println!("🚀 Started Server {}", addr);
    axum::serve(listener, app).await.unwrap()
}
