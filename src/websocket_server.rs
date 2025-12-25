use env_logger::Target;
use futures_util::{SinkExt, StreamExt};
use log::{LevelFilter, error, info, warn};
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::time::{Duration, interval};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use dotenvy::dotenv;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PriceUpdate {
    symbol: String,
    price: f64,
    source: String,
    timestamp: i64,
}

async fn handle_client(stream: TcpStream, mut rx: broadcast::Receiver<PriceUpdate>) {
    let addr = stream
        .peer_addr()
        .expect("connected streams should have a peer address");
    info!("New client connected: {}", addr);

    let ws_stream = match accept_async(stream).await {
        Ok(ws) => ws,
        Err(e) => {
            error!("WebSocket handshake failed: {}", e);
            return;
        }
    };

    let (mut write, mut read) = ws_stream.split();

    // Message de bienvenue
    let welcome = serde_json::json!({
        "type": "connected",
        "message": "Connected to stock price feed"
    });

    if write
        .send(Message::Text(welcome.to_string().into()))
        .await
        .is_err()
    {
        return;
    }

    loop {
        tokio::select! {
            // Recevoir les broadcasts et les envoyer à ce client
            Ok(price_update) = rx.recv() => {
                let json = match serde_json::to_string(&price_update) {
                    Ok(j) => j,
                    Err(e) => {
                        error!("Failed to serialize price update: {}", e);
                        continue;
                    }
                };

                if write.send(Message::Text(json.into())).await.is_err() {
                    info!("Client disconnected: {}", addr);
                    break;
                }
            }

            // Gérer les messages entrants du client
            msg = read.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        info!("Received from {}: {}", addr, text);
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        info!("Client closed connection: {}", addr);
                        break;
                    }
                    Some(Err(e)) => {
                        warn!("WebSocket error: {}", e);
                        break;
                    }
                    _ => {}
                }
            }
        }
    }

    info!("Connection handler finished: {}", addr);
}

// 🆕 Polling de la base de données
async fn poll_database(
    pool: &PgPool,
    tx: &broadcast::Sender<PriceUpdate>,
) -> Result<(), sqlx::Error> {
    let prices = sqlx::query_as::<_, (String, f64, String, i64)>(
        r#"
        SELECT DISTINCT ON (symbol, source)
            symbol, CAST(price AS FLOAT8) as price, source, timestamp
        FROM stock_prices
        ORDER BY symbol, source, timestamp DESC
        "#,
    )
    .fetch_all(pool)
    .await?;

    for (symbol, price, source, timestamp) in prices {
        let update = PriceUpdate {
            symbol,
            price,
            source,
            timestamp,
        };
        let _ = tx.send(update);
    }

    Ok(())
}

// 🆕 Poller de base de données (toutes les 5 secondes)
async fn database_poller(pool: PgPool, tx: broadcast::Sender<PriceUpdate>) {
    let mut interval = interval(Duration::from_secs(5));

    loop {
        interval.tick().await;

        if let Err(e) = poll_database(&pool, &tx).await {
            error!("Database poll error: {}", e);
        } else {
            info!("Polled database and broadcasted updates");
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::new()
        .target(Target::Stdout)
        .filter_level(LevelFilter::Info)
        .init();

    // Charger .env
    dotenv().ok();

    // Connexion à PostgreSQL
    let database_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:password@localhost/stockdb".to_string());

    info!("Connecting to database...");
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(30))
        .connect(&database_url)
        .await?;

    info!("✅ Connected to database");

    // Créer un canal broadcast
    let (tx, _) = broadcast::channel::<PriceUpdate>(100);

    // Lancer le poller de base de données
    let tx_clone = tx.clone();
    tokio::spawn(async move {
        database_poller(pool, tx_clone).await;
    });

    // Ajouter le compteur de clients
    let client_count = Arc::new(AtomicUsize::new(0));

    // Démarrer le serveur WebSocket
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    info!("🚀 WebSocket server listening on ws://127.0.0.1:8080");

    // 🆕 MODIFIE LA BOUCLE ICI
    while let Ok((stream, _)) = listener.accept().await {
        let rx = tx.subscribe();
        let count = client_count.clone(); // 👈 Clone le compteur pour cette tâche
        
        tokio::spawn(async move {
            // Incrémenter au début
            count.fetch_add(1, Ordering::SeqCst);
            let current = count.load(Ordering::SeqCst);
            info!("✅ Client connected. Total clients: {}", current);
            
            // Gérer le client
            handle_client(stream, rx).await;
            
            // Décrémenter à la fin
            count.fetch_sub(1, Ordering::SeqCst);
            let current = count.load(Ordering::SeqCst);
            info!("❌ Client disconnected. Total clients: {}", current);
        });
    }

    Ok(())
}