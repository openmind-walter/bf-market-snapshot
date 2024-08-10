use bf_common_utils::retrieve_market_change::retrieve_market_change;
use bf_model::{
    full_update::{transform_market_change, MarketChange},
    market_status::MarketStatus,
};
mod config;

use axum::{
    extract::{Json, State},
    http::{
        header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE},
        HeaderValue, Method, StatusCode,
    },
    response::IntoResponse,
    routing::{get, post},
    Router,
};

// use chrono::Duration;
use config::Config;
use dotenv::dotenv;
use futures::future::join_all;
use serde_json::{json, Value};

use redis::Client;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::Arc,
};
use tokio::sync::Mutex;
use tower_http::cors::AllowOrigin;
use tower_http::cors::CorsLayer;

#[derive(Serialize, Deserialize, Debug)]
struct SnapshotRequest {
    market_ids: String,
    statuses: Option<String>,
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
    // Collect market_ids as Vec<String> to own the strings
    let market_ids: Vec<String> = payload
        .market_ids
        .split(',')
        .map(|s| s.to_string())
        .collect();
    let cache_requests: Vec<_> = market_ids
        .iter()
        .map(|market_id| {
            let conn = Arc::clone(&conn);
            let n_shards = data.env.n_shards;
            let market_id = market_id.clone(); // Clone the String to move into the async block
            async move {
                let mut conn = conn.lock().await;
                match retrieve_market_change(&mut *conn, &market_id, n_shards).await {
                    Some(mc) => {
                        if let Some(md) = mc.market_definition {
                            if md.status.to_value() >= MarketStatus::CLOSED as i32 {
                                // CLOSED or Above
                                return Ok(market_id);
                            }
                        }
                        Err(())
                    }
                    None => {
                        // Err(())
                        return Ok(market_id);
                    }
                }
            }
        })
        .collect();

    let results: Vec<Result<String, ()>> = join_all(cache_requests).await;

    let successful_results: Vec<String> = results
        .into_iter()
        .filter_map(|result| result.ok())
        .collect();

    Ok((StatusCode::OK, Json(successful_results)))
}

// async fn fetch_status(
//     State(data): State<Arc<AppState>>,
//     Json(payload): Json<SnapshotRequest>,
// ) -> Result<impl IntoResponse, (StatusCode, Json<Value>)> {
//     let conn = match data.redis_client.get_multiplexed_async_connection().await {
//         Ok(conn) => Arc::new(Mutex::new(conn)),
//         Err(_) => {
//             return Err((
//                 StatusCode::INTERNAL_SERVER_ERROR,
//                 Json(json!({"error": "Failed to connect to Redis"})),
//             ));
//         }
//     };

//     // Collect market_ids as Vec<String> to own the strings
//     let market_ids: Vec<String> = payload.market_ids.split(',').map(String::from).collect();

//     // Create cache requests to retrieve market changes
//     let cache_requests: Vec<_> = market_ids
//         .iter()
//         .map(|market_id| {
//             let conn = Arc::clone(&conn);
//             let n_shards = data.env.n_shards;
//             let market_id_ref = market_id; // Use a reference instead of cloning
//             async move {
//                 let mut conn = conn.lock().await;
//                 match retrieve_market_change(&mut *conn, market_id_ref, n_shards).await {
//                     Some(mc) => {
//                         if let Some(md) = mc.market_definition {
//                             let status = md.status.to_value();
//                             Ok((market_id_ref.clone(), status)) // Return tuple
//                         } else {
//                             println!("MNF");
//                             Err(())
//                         }
//                     }
//                     None => {
//                         Ok((market_id_ref.clone(), 0)) // Return tuple
//                     }
//                 }
//             }
//         })
//         .collect();

//     let results: Vec<Result<(String, i32), ()>> = join_all(cache_requests).await;

//     // Create a HashMap to categorize market IDs by status
//     let mut status_map: HashMap<i32, Vec<String>> = HashMap::new();

//     for result in results {
//         if let Ok((market_id, status)) = result {
//             status_map.entry(status).or_default().push(market_id);
//         }
//     }

//     // Convert the HashMap into a JSON object
//     let json_result = json!(status_map);

//     Ok((StatusCode::OK, Json(json_result)))
// }

async fn fetch_status(
    State(data): State<Arc<AppState>>,
    Json(payload): Json<SnapshotRequest>,
) -> Result<impl IntoResponse, (StatusCode, Json<Value>)> {
    let conn = match data.redis_client.get_multiplexed_async_connection().await {
        Ok(conn) => Arc::new(Mutex::new(conn)),
        Err(_) => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "Failed to connect to Redis"})),
            ));
        }
    };

    // Collect market_ids as Vec<String>
    let market_ids: Vec<String> = payload.market_ids.split(',').map(String::from).collect();

    // Parse the optional `statuses` parameter into a HashSet<i32>
    let status_set: Option<HashSet<i32>> = payload.statuses.as_deref().map(|s| {
        s.split(',')
            .filter_map(|status| status.parse::<i32>().ok())
            .collect()
    });

    // Create cache requests to retrieve market changes
    let cache_requests: Vec<_> = market_ids
        .iter()
        .map(|market_id| {
            let conn = Arc::clone(&conn);
            let n_shards = data.env.n_shards;
            let market_id_ref = market_id;
            async move {
                let mut conn = conn.lock().await;
                match retrieve_market_change(&mut *conn, market_id_ref, n_shards).await {
                    Some(mc) => {
                        if let Some(md) = mc.market_definition {
                            let status = md.status.to_value();
                            Ok((market_id_ref.clone(), status)) // Return tuple
                        } else {
                            Err(())
                        }
                    }
                    None => {
                        Ok((market_id_ref.clone(), 0)) // Return tuple
                    }
                }
            }
        })
        .collect();

    let results: Vec<Result<(String, i32), ()>> = join_all(cache_requests).await;

    // Create a HashMap to categorize market IDs by status
    let mut status_map: HashMap<i32, Vec<String>> = HashMap::new();

    for result in results {
        if let Ok((market_id, status)) = result {
            // If `statuses` is provided, only include market IDs with matching statuses
            if status_set
                .as_ref()
                .map_or(true, |set| set.contains(&status))
            {
                status_map.entry(status).or_default().push(market_id);
            }
        }
    }

    // Convert the HashMap into a JSON object
    let json_result = json!(status_map);

    Ok((StatusCode::OK, Json(json_result)))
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
        .route("/market/status", post(fetch_status))
        .route("/fetch_status", post(fetch_status))
        .layer(cors)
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


         curl -X POST \
     -H "Content-Type: application/json" \
     -d '{
  "market_ids": "bf_1.231332545,bf_1.231311750,bf_1.231311930,bf_1.231310461,bf_1.231310641,bf_1.231340314,bf_1.231312020,bf_1.231340224,bf_1.231322979,bf_1.231310551,bf_1.231322891,bf_1.231183240,bf_1.231308409,bf_1.231317344,bf_1.231302274,bf_1.231311840,bf_1.231316141,bf_1.231270694,bf_1.231320116,bf_1.231335493,bf_1.231302544,bf_1.231340464,bf_1.231311489,bf_1.231326804,bf_1.231328174,bf_1.231253302,bf_1.231328084,bf_1.231317525,bf_1.231175175,bf_1.231271410"
}' \
     http://localhost:8080/market_status


https://scratch-feed-rust.aggregator.club/market_status

"bf_1.231560956,bf_1.231603624,bf_1.231544042,bf_1.231579597,bf_1.231569314,bf_1.231611074,bf_1.231624362,bf_1.231513889,bf_1.231611167"

 FEED_URL=https://dev-feed-rust.bookiekit.net/market_status
    curl -v \
        -H "Content-Type: application/json" \
        -d '{"market_ids":"bf_1.231560956,bf_1.231603624,bf_1.231544042,bf_1.231579597,bf_1.231569314,bf_1.231611074,bf_1.231624362,bf_1.231513889,bf_1.231611167"}' \
        ${FEED_URL}



 FEED_URL=https://dev-feed-rust.bookiekit.net/fetch_status
    curl -v -X POST \
        -H "Content-Type: application/json" \
        -d '{"market_ids":"bf_1.231560956,bf_1.231603624,bf_1.231544042,bf_1.231579597,bf_1.231569314,bf_1.231611074,bf_1.231624362,bf_1.231513889,bf_1.231611167"}' \
        ${FEED_URL}



 FEED_URL=http://localhost:8080/fetch_status
    curl -v -X POST \
        -H "Content-Type: application/json" \
        -d '{"market_ids":"bf_1.231560956,bf_1.231603624,bf_1.231544042,bf_1.231579597,bf_1.231569314,bf_1.231611074,bf_1.231624362,bf_1.231513889,bf_1.231611167", "statuses": "0"}' \
        ${FEED_URL}


     */
