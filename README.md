# poly-v1

Polymarket BTC trading bot with a local HTTP API for manual/automated order execution.

## Apps

| File | Port | Market |
|------|------|--------|
| `app.py` | 8899 | BTC Up/Down 15m |
| `app-5m.py` | 8898 | BTC Up/Down 5m |

## Setup

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp env.example .env
# edit .env with your credentials
```

## Running

```bash
# Direct
source .venv/bin/activate
uvicorn app-5m:app --port 8898

# Via pm2
pm2 start "uvicorn app-5m:app --port 8898" --name poly-5m
pm2 restart poly-5m
pm2 logs poly-5m
```

## API

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/status` | Current position, prices, P&L |
| POST | `/buy_up` | Buy YES token (market order) |
| POST | `/buy_down` | Buy NO token (market order) |
| POST | `/sell_all` | Sell entire position immediately |

## Auto-sell

The bot monitors your position and auto-sells when:
- **Stop-loss**: bid drops `STOP_LOSS_CENTS` below entry (default 10¢)
- **Take-profit**: bid rises `TAKE_PROFIT_CENTS` above entry (default 15¢)
- **Ceiling**: bid reaches `TAKE_PROFIT_CEIL` (default 95¢)

Set `MANUAL=true` to disable take-profit (stop-loss still fires).

## Config

See `env.example` for all environment variables.
