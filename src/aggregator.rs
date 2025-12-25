// use rand::Rng;
// use std::time::Instant;
// use tokio::time::{sleep, Duration};
use reqwest;
use serde::Deserialize;
use dotenvy::{self, dotenv};
use std::env;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use chrono::Utc;
use tokio::signal;
use tokio::time::{interval, Duration};
use tracing::{info, error, instrument};




// Part1
// async fn fetch_mock_price(symbol: &str) -> f64 {
//     sleep(Duration::from_millis(500)).await;
//     let price = rand::rng().random_range(100.0..500.0);
//     println!("Fetched price for {symbol}: ${price}");
//     return price
// }



//Part2
// #[derive(Deserialize, Debug)]
// struct GlobalQuote {
//     #[serde(rename = "Global Quote")]
//     quote: Quote,
// }

// #[derive(Deserialize, Debug)]
// struct Quote {
//     #[serde(rename = "01. symbol")]
//     symbol: String,
//     #[serde(rename = "05. price")]
//     price: String,
// }

// struct StockPrice { 
//     symbol: String, 
//     price: f64, 
//     source: String, 
//     timestamp: i64 
// }

// #[derive(Deserialize, Debug)]
// struct FinnhubQuote {
//     c: f64,
//     t: i64,
// }

// async fn fetch_alpha_vantage(symbol: &str) -> Result<f64, Box<dyn std::error::Error>> {
//     dotenv::dotenv().ok();
//     let api_key = env::var("ALPHA_VANTAGE_KEY")?;
//     let url = format!(
//         "https://www.alphavantage.co/query?function=GLOBAL_QUOTE&symbol={}&apikey={}",
//         symbol, api_key
//     );

//     let resp = reqwest::get(&url)
//         .await?
//         .json::<GlobalQuote>()
//         .await?;

//     Ok(resp.quote.price.parse()?)
// } 


// async fn fetch_finnhub(symbol: &str) -> Result<StockPrice, Box<dyn std::error::Error>> {
//     dotenv::dotenv().ok();
//     let api_key = env::var("FINNHUB_KEY")?;
//     let url = format!(
//         "https://finnhub.io/api/v1/quote?symbol={}&token={}",
//         symbol, api_key
//     );
//     println!("url: {}", url);

//     let resp = reqwest::get(&url)
//         .await?
//         .json::<FinnhubQuote>()
//         .await?;

//     Ok(StockPrice {
//         symbol: symbol.to_string(),
//         price: resp.c,
//         source: "Finnhub".to_string(),
//         timestamp: resp.t,
//     })
// }

// #[tokio::main]
// async fn main() -> Result<(), Box<dyn std::error::Error>> {
//     let (alpha_result, finnhub_result) = tokio::join!(
//         fetch_alpha_vantage("AAPL"),
//         fetch_finnhub("AAPL")
//     );

//     match alpha_result {
//         Ok(price) => println!("Alpha Vantage: ${:.2}", price),
//         Err(e) => println!("Error from Alpha Vantage: {}", e),
//     }

//     match finnhub_result {
//         Ok(stock) => println!(
//             "Finnhub: {} price ${:.2} (timestamp: {})",
//             stock.symbol, stock.price, stock.timestamp
//         ),
//         Err(e) => println!("Error from Finnhub: {}", e),
//     }

//     Ok(())
// }


//------------------PARTI 3---------------------------


// Structures Alpha Vantage (inchangé)
// #[derive(Deserialize, Debug)]
// struct GlobalQuote {
//     #[serde(rename = "Global Quote")]
//     quote: Quote,
// }

// #[derive(Deserialize, Debug)]
// struct Quote {
//     #[serde(rename = "01. symbol")]
//     symbol: String,
//     #[serde(rename = "05. price")]
//     price: String,
// }

// Structure unifiée (inchangé)
// #[derive(Debug, Clone)]
// struct StockPrice { 
//     symbol: String, 
//     price: f64, 
//     source: String, 
//     timestamp: i64 
// }

// Structure Finnhub (inchangé)
// #[derive(Deserialize, Debug)]
// struct FinnhubQuote {
//     c: f64,
//     t: i64,
// }


// async fn save_price(pool: &PgPool, price: &StockPrice) -> Result<(), sqlx::Error> {
//     sqlx::query(
//         "INSERT INTO stock_prices (symbol, price, source, timestamp) VALUES ($1, $2, $3, $4)"
//     )
//     .bind(&price.symbol)
//     .bind(price.price)
//     .bind(&price.source)
//     .bind(price.timestamp)
//     .execute(pool)
//     .await?;
    
//     Ok(())
// }

// Fonctions fetch (inchangées)
// async fn fetch_alpha_vantage(symbol: &str) -> Result<StockPrice, Box<dyn std::error::Error>> {
//     dotenv().ok();
//     let api_key = env::var("ALPHA_VANTAGE_KEY")?;
//     let url = format!(
//         "https://www.alphavantage.co/query?function=GLOBAL_QUOTE&symbol={}&apikey={}",
//         symbol, api_key
//     );

//     let resp = reqwest::get(&url)
//         .await?
//         .json::<GlobalQuote>()
//         .await?;

//     let price: f64 = resp.quote.price.parse()?;
    
//     Ok(StockPrice {
//         symbol: symbol.to_string(),
//         price,
//         source: "Alpha Vantage".to_string(),
//         timestamp: Utc::now().timestamp(),
//     })
// }

// async fn fetch_finnhub(symbol: &str) -> Result<StockPrice, Box<dyn std::error::Error>> {
//     dotenv().ok();
//     let api_key = env::var("FINNHUB_KEY")?;
//     let url = format!(
//         "https://finnhub.io/api/v1/quote?symbol={}&token={}",
//         symbol, api_key
//     );

//     let resp = reqwest::get(&url)
//         .await?
//         .json::<FinnhubQuote>()
//         .await?;

//     Ok(StockPrice {
//         symbol: symbol.to_string(),
//         price: resp.c,
//         source: "Finnhub".to_string(),
//         timestamp: resp.t,
//     })
// }

// #[tokio::main]
// async fn main() -> Result<(), Box<dyn std::error::Error>> {
//     dotenv().ok();
    
//     🆕 Connexion à PostgreSQL
//     let database_url = env::var("DATABASE_URL")?;
//     let pool = PgPoolOptions::new()
//         .max_connections(5)
//         .connect(&database_url)
//         .await?;
    
//     println!("✅ Connected to database");

//     Symboles à fetcher
//     let symbols = vec!["AAPL", "GOOGL", "MSFT"];
    
//     for symbol in symbols {
//         println!("\n📊 Fetching prices for {}...", symbol);
        
//         Fetch en parallèle
//         let (alpha_result, finnhub_result) = tokio::join!(
//             fetch_alpha_vantage(symbol),
//             fetch_finnhub(symbol)
//         );

//         Sauvegarder Alpha Vantage
//         match alpha_result {
//             Ok(price) => {
//                 println!("  Alpha Vantage: ${:.2}", price.price);
//                 if let Err(e) = save_price(&pool, &price).await {
//                     println!("  ❌ Failed to save: {}", e);
//                 } else {
//                     println!("  ✅ Saved to database");
//                 }
//             }
//             Err(e) => println!("  ❌ Alpha Vantage error: {}", e),
//         }

//         Sauvegarder Finnhub
//         match finnhub_result {
//             Ok(price) => {
//                 println!("  Finnhub: ${:.2}", price.price);
//                 if let Err(e) = save_price(&pool, &price).await {
//                     println!("  ❌ Failed to save: {}", e);
//                 } else {
//                     println!("  ✅ Saved to database");
//                 }
//             }
//             Err(e) => println!("  ❌ Finnhub error: {}", e),
//         }
//     }

//     println!("\n🎉 All done!");
//     Ok(())
// }

// --------------------------PARTI 4---------------------------------

// Structures Alpha Vantage
#[derive(Deserialize, Debug)]
struct GlobalQuote {
    #[serde(rename = "Global Quote")]
    quote: Quote,
}

#[derive(Deserialize, Debug)]
struct Quote {
    #[serde(rename = "01. symbol")]
    symbol: String,
    #[serde(rename = "05. price")]
    price: String,
}

// Structure unifiée
#[derive(Debug, Clone)]
struct StockPrice { 
    symbol: String, 
    price: f64, 
    source: String, 
    timestamp: i64 
}

// Structure Finnhub
#[derive(Deserialize, Debug)]
struct FinnhubQuote {
    c: f64,
    t: i64,
}

// Configuration
struct Config {
    symbols: Vec<String>,
    database_url: String,
}

// 🔧 Sauvegarde dans la DB
#[instrument(skip(pool))]
async fn save_price(pool: &PgPool, price: &StockPrice) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO stock_prices (symbol, price, source, timestamp) VALUES ($1, $2, $3, $4)"
    )
    .bind(&price.symbol)
    .bind(price.price)
    .bind(&price.source)
    .bind(price.timestamp)
    .execute(pool)
    .await?;
    
    Ok(())
}

// 🌐 Fetch Alpha Vantage
#[instrument]
async fn fetch_alpha_vantage(symbol: &str) -> Result<StockPrice, Box<dyn std::error::Error>> {
    let api_key = env::var("ALPHA_VANTAGE_KEY")?;
    let url = format!(
        "https://www.alphavantage.co/query?function=GLOBAL_QUOTE&symbol={}&apikey={}",
        symbol, api_key
    );

    let resp = reqwest::get(&url)
        .await?
        .json::<GlobalQuote>()
        .await?;

    let price: f64 = resp.quote.price.parse()?;
    
    Ok(StockPrice {
        symbol: symbol.to_string(),
        price,
        source: "Alpha Vantage".to_string(),
        timestamp: Utc::now().timestamp(),
    })
}

// 🌐 Fetch Finnhub
#[instrument]
async fn fetch_finnhub(symbol: &str) -> Result<StockPrice, Box<dyn std::error::Error>> {
    let api_key = env::var("FINNHUB_KEY")?;
    let url = format!(
        "https://finnhub.io/api/v1/quote?symbol={}&token={}",
        symbol, api_key
    );

    let resp = reqwest::get(&url)
        .await?
        .json::<FinnhubQuote>()
        .await?;

    Ok(StockPrice {
        symbol: symbol.to_string(),
        price: resp.c,
        source: "Finnhub".to_string(),
        timestamp: resp.t,
    })
}

// 🔄 Fetch et sauvegarde pour tous les symboles
#[instrument(skip(pool))]
async fn fetch_and_save_all(pool: &PgPool, symbols: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    info!("Starting fetch cycle for {} symbols", symbols.len());

    for symbol in symbols {
        info!("Fetching {}", symbol);
        
        // Fetch en parallèle
        let (alpha_result, finnhub_result) = tokio::join!(
            fetch_alpha_vantage(symbol),
            fetch_finnhub(symbol)
        );

        // Sauvegarder Alpha Vantage
        if let Ok(price) = alpha_result {
            info!("{} Alpha Vantage: ${:.2}", symbol, price.price);
            if let Err(e) = save_price(pool, &price).await {
                error!("Failed to save Alpha Vantage price for {}: {}", symbol, e);
            }
        } else if let Err(e) = alpha_result {
            error!("Alpha Vantage error for {}: {}", symbol, e);
        }

        // Sauvegarder Finnhub
        if let Ok(price) = finnhub_result {
            info!("{} Finnhub: ${:.2}", symbol, price.price);
            if let Err(e) = save_price(pool, &price).await {
                error!("Failed to save Finnhub price for {}: {}", symbol, e);
            }
        } else if let Err(e) = finnhub_result {
            error!("Finnhub error for {}: {}", symbol, e);
        }
    }

    info!("Completed fetch cycle");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 📊 Setup logging
    tracing_subscriber::fmt()
    .with_target(false)  
    .with_level(false)   
    .compact()           
    .init();

    info!("🚀 Starting stock price aggregator");

    // Charger les variables d'environnement
    dotenv().ok();

    // Configuration
    let config = Config {
        symbols: vec![
            "AAPL".to_string(), 
            "GOOGL".to_string(), 
            "MSFT".to_string()
        ],
        database_url: env::var("DATABASE_URL")?,
    };

    // 🔌 Connexion PostgreSQL
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&config.database_url)
        .await?;

    info!("✅ Connected to database");

    // ⏱️ Créer un interval de 60 secondes
    let mut fetch_interval = interval(Duration::from_secs(60));

    // 🔁 Boucle principale
    info!("Starting periodic fetch (every 60 seconds). Press Ctrl+C to stop.");
    
    loop {
        tokio::select! {
            _ = fetch_interval.tick() => {
                if let Err(e) = fetch_and_save_all(&pool, &config.symbols).await {
                    error!("Error during fetch cycle: {}", e);
                }
            }
            _ = signal::ctrl_c() => {
                info!("🛑 Shutdown signal received");
                break;
            }
        }
    }

    // 🧹 Graceful shutdown
    info!("Closing database connections...");
    pool.close().await;
    info!("✅ Shutdown complete");

    Ok(())
}