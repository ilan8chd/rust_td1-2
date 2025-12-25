# Rust Async Workshop - TD1 & TD2

## TD1 : Stock Price Aggregator
Application asynchrone qui récupère les prix d'actions depuis Alpha Vantage et Finnhub, puis les stocke dans PostgreSQL.

## TD2 : WebSocket Real-Time Dashboard
Serveur WebSocket qui diffuse les prix en temps réel à plusieurs clients via un dashboard web.

## Installation
```bash
# Cloner le repo
git clone https://github.com/ton-username/rust-td.git
cd rust-td

# Copier .env.example vers .env et remplir les clés API
cp .env.example .env

# Installer les dépendances
cargo build
```

## Configuration PostgreSQL
```sql
CREATE DATABASE stockdb;
\c stockdb

CREATE TABLE stock_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    price DECIMAL(10, 2) NOT NULL,
    source VARCHAR(50) NOT NULL,
    timestamp BIGINT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_symbol_timestamp ON stock_prices(symbol, timestamp DESC);
```

## Utilisation

### TD1 : Agrégateur
```bash
cargo run --bin aggregator
```

### TD2 : WebSocket Server
```bash
cargo run --bin websocket_server
```

Puis ouvrir `dashboard_test.html` dans le navigateur.

## Technologies
- Rust + Tokio (async runtime)
- PostgreSQL + SQLx
- WebSocket (tokio-tungstenite)
- Reqwest (HTTP client)