use std::env;

fn get_env_var(var_name: &str) -> String {
    //    std::env::var(var_name).unwrap_or_else(|_| panic!("{} must be set", var_name))
    println!("{}", var_name);
    std::env::var(var_name).expect("variable not set")
}

#[derive(Debug, Clone)]
pub struct Config {
    pub redis_url: String,
    pub n_shards: usize,
    pub allowed_origins: String,
}

impl Config {
    pub fn init() -> Config {
        let redis_url = get_env_var("REDIS_STREAMS_URL");
        let n_shards = env::var("N_SHARDS")
            .unwrap_or_else(|_| "1".to_string())
            .parse::<usize>()
            .expect("Invalid number of shards");
        let allowed_origins: String = get_env_var("ALLOWED_ORIGINS");

        Config {
            redis_url,
            n_shards,
            allowed_origins,
        }
    }
}
