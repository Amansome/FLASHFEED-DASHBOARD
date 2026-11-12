<h1 align="center">⚡ FlashFeed</h1>

<p align="center">
  <b>Real-time market intelligence for retail investors</b><br/>
  News, social sentiment, screeners and momentum signals in one live dashboard.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/30%2B-data%20sources-2563eb?style=flat-square" />
  <img src="https://img.shields.io/badge/8%2C000%2B-US%20equities-2563eb?style=flat-square" />
  <img src="https://img.shields.io/badge/FinBERT-sentiment-7c3aed?style=flat-square" />
  <img src="https://img.shields.io/badge/Kafka-streaming-231F20?style=flat-square&logo=apachekafka" />
  <img src="https://img.shields.io/badge/React-TypeScript-61DAFB?style=flat-square&logo=react&logoColor=white" />
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white" />
</p>

FlashFeed works like a Bloomberg-style terminal for retail investors. It collects financial news, social media posts, screener data and live prices from **30+ sources**, scores sentiment with **FinBERT**, streams everything through **Kafka**, and shows it in an 8-page React dashboard covering **8,000+ US stocks**.

## How it works

```mermaid
flowchart LR
  A["📰 News"] --> K(("Kafka"))
  B["💬 Social"] --> K
  C["📊 Screeners"] --> K
  K --> S["🧠 FinBERT<br/>sentiment"]
  S --> M[("MongoDB<br/>+ Redis")]
  M --> UI["⚛️ React<br/>dashboard"]
```

| Layer | What it does |
|---|---|
| **Ingestion** | Python workers pull from PR Newswire, GlobeNewswire, BusinessWire, Benzinga, SEC filings, Reddit, StockTwits, Bluesky, X, Finviz Elite, TradingView and Schwab |
| **Streaming** | Kafka producers and consumers move each item through deduplication, ticker extraction and sentiment scoring |
| **Sentiment** | Two paths: a rule-based engine (500 articles in under 30 s) and FinBERT for higher accuracy |
| **Storage** | MongoDB is the main store; Redis caches quotes for 60 s and backs off for 5 min when a source fails |
| **API** | Express and Hono (TypeScript) REST server |
| **Frontend** | React 18, TypeScript, Vite, Tailwind, SWR and TradingView lightweight-charts |

## Highlights

- **Charts:** candlesticks with Bollinger Bands, RSI and MACD, with social-media volume and sentiment overlaid on price.
- **Instant timeframes:** the server sends only 1-minute bars; the browser resamples them to 5m, 15m, 30m and 1h and recomputes every indicator, with no extra server call.
- **Momentum trade watch:** ranks stocks by price momentum, social volume and news sentiment together.
- **News-to-price correlation:** measures how headlines line up with price moves.
- **Screeners:** fundamental and technical filters over 8,000+ US stocks, plus entry and exit screeners.

## Team

Built as a team capstone with [@OtisMurray](https://github.com/OtisMurray) and [@Rybread15325](https://github.com/Rybread15325).

**[@Amansome](https://github.com/Amansome) built:**
- The sentiment charting system (`/sentcharts`)
- The Entry Screener, Exit Screener and Window Mirror pages
- The move of candlestick charts to lightweight-charts v5
- Automatic re-login for the Finviz Elite chart service
- Production deployment: frontend and backend on one Railway origin, a Vercel API proxy, a Debian-slim Docker base, and a CI job that syncs from upstream

---

## Quick Start (Local Development with Docker)

> ⚠️ This is the standard local setup that runs on your own machine. It uses Docker Compose with all services including Kafka.

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- [Node.js](https://nodejs.org/) v18+ installed

### Step 1: Clone and enter the project
```bash
git clone https://github.com/Amansome/FLASHFEED-DASHBOARD.git
cd FLASHFEED-DASHBOARD
```

### Step 2: Create your environment file
```bash
cp .env.example .env
```

No changes needed — the defaults work out of the box.

### Step 3: Start all Docker services
```bash
docker compose up -d mongo redis zookeeper kafka kafka-init kafka-consumer backend
```

This starts:
| Service | Purpose | Port |
|---------|---------|------|
| **MongoDB** | Database for articles, social posts, screeners | 27017 |
| **Redis** | Caching layer for fast data access | 6379 |
| **Zookeeper** | Kafka coordination | 2181 |
| **Kafka** | Event streaming for real-time updates | 9092 |
| **Kafka Consumer** | Processes streamed events | — |
| **Backend** | REST API server | 3001 |

### Step 4: Start the frontend
```bash
cd app
npm install
npm run dev
```

### Step 5: Open the dashboard
Visit **http://localhost:5173** in your browser.

---

## Architecture

```
Frontend (Vite+React)  →  Backend (Express)  →  MongoDB
                              ↕                      
                            Redis (Cache)             
                              ↕                      
                            Kafka (Events)            
```

### Data Pipeline
1. **RSS Workers** fetch news from PR Newswire, GlobeNewswire, BusinessWire
2. **Screener Workers** pull data from Finviz Elite, TradingView
3. **Social Workers** collect posts from Reddit, StockTwits, Bluesky
4. **Sentiment Engine** classifies articles and social posts
5. **All data** flows through Kafka → processed → stored in MongoDB → cached in Redis

### Dashboard Pages
| Page | Description |
|------|-------------|
| **Overview** | Market status, recent articles, sentiment stats |
| **News** | Financial news with sentiment badges |
| **Screener** | Stock screener with fundamental & technical filters |
| **Social Feed** | Live social media posts with ticker matching |
| **Charts** | Candlestick charts with Bollinger Bands, RSI, MACD |
| **Momentum** | Top momentum movers with trade watch signals |
| **Correlation** | News-to-price correlation analysis |
| **Settings** | Manage keywords, sources, API connections |

---

## Configuration

### Environment Variables (`.env`)

All variables are optional with sensible defaults. The dashboard works without setting any API keys.

| Variable | Default | Purpose |
|----------|---------|---------|
| `CORS_ORIGIN` | `*` | Allowed origins for browser API calls |
| `DEFAULT_FETCH_MODE` | `fast` | `fast` or `full` data refresh mode |
| `MONGO_SERVER_SELECTION_TIMEOUT_MS` | `3000` | MongoDB connection timeout |

### API Keys (optional)

Only needed for premium/authenticated data sources:

| Variable | Source |
|----------|--------|
| `FINVIZ_AUTH_TOKEN` | Finviz Elite screener |
| `BENZINGA_API_KEY` | Benzinga news |
| `X_BEARER_TOKEN` | X/Twitter API |
| `REDDIT_CLIENT_ID` | Reddit API |
| `SCHWAB_ACCESS_TOKEN` | Charles Schwab |

---

## Team Access

To share your running dashboard with someone on the same network:

1. **Find your local IP:**
   ```bash
   ipconfig getifaddr en0   # macOS
   ipconfig                  # Windows
   ```

2. **They open** `http://YOUR_IP:5173` in their browser — no setup needed on their end.

---

## Troubleshooting

### `docker compose` command not found
Use `docker-compose` (with hyphen) on older Docker versions.

### Port already in use
Stop existing services on ports 3001, 5173, 27017, 6379, or 9092.

### Blank page or API errors
- Check running containers: `docker compose ps`
- View backend logs: `docker logs feedflash-backend`
- The Vite dev server proxies `/api` requests to `http://localhost:3001`

### CORS errors
Default `CORS_ORIGIN=*` allows all origins. To restrict:
```bash
CORS_ORIGIN=http://your-domain.com,http://localhost:5173
```

---

## Data Fetching

Click the **fetch button** in the top bar for a fast data refresh. For a full refresh:

```bash
curl -X POST "http://localhost:3001/api/fetch?mode=full"
```

Run the social collector for specific tickers:
```bash
docker exec feedflash-backend python3 1_News/pipeline/fetch_social_to_mongo.py
```

---


| Service | Check Command |
|---------|---------------|
| Redis | `docker exec feedflash-redis redis-cli ping` |
| Kafka | `docker exec feedflash-kafka kafka-topics --bootstrap-server localhost:9092 --list` |
| MongoDB | `docker exec feedflash-mongo mongosh --eval "db.runCommand({ ping: 1 })" --quiet` |
| Backend | `curl http://localhost:3001/api/health` |
