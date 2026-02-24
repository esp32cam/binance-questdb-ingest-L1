import asyncio
import json
from collections import defaultdict
from datetime import datetime, timezone, timedelta
import os
import websockets
from questdb.ingress import Sender

# ================== ตั้งค่า ==================
HOST = os.getenv("QUESTDB_HOST", "metro.proxy.rlwy.net")
PORT = os.getenv("QUESTDB_PORT", "25708")
BANGKOK_TZ = timedelta(hours=7)  # Bangkok UTC+7
# ===========================================

TICKERS = ['BTC', 'ETH', 'BNB', 'SOL', 'XRP', 'ADA', 'DOT', 'AVAX', 'LINK', 'LTC', 'BCH', 'TRX', 'MATIC', 'SUI', 'APT', 'NEAR', 'TIA', 'ATOM', 'ALGO', 'STX', 'EGLD', 'KAS', 'USDT', 'USDC', 'FDUSD', 'DAI', 'FRAX', 'RLUSD', 'DOGE', 'SHIB', 'PEPE', 'FLOKI', 'BONK', 'WIF', 'MEW', 'NEIRO', 'BRETT', 'FARTCOIN', 'POPCAT', 'MOODENG', 'GOAT', 'FET', 'TAO', 'RENDER', 'HYPE', 'AKT', 'AR', 'FIL', 'GRT', 'ICP', 'THETA', 'LPT', 'JASMY', 'IO', 'NOS', 'PLANCK', 'AAVE', 'UNI', 'SUSHI', 'CRV', 'MKR', 'DYDX', 'SNX', '1INCH', 'PYTH', 'API3', 'JUP', 'ENA', 'PENDLE', 'RAY', 'BREV', 'ZENT', 'ATH', 'CGPT', 'COOKIE', 'ZKC', 'KAITO', 'MORPHO', 'SOMI', 'TURTLE', 'SENT', 'HYPER', 'ZAMA', 'GALA', 'AXS', 'SAND', 'MANA', 'ILV', 'IMX', 'BEAM']

SYMBOLS = [f"{t}USDT" for t in TICKERS if t not in ['USDT','USDC','DAI','FDUSD','FRAX','RLUSD']]
SYMBOLS = list(dict.fromkeys(SYMBOLS))

# Buffer สำหรับ L1 snapshot ล่าสุด
buffer = defaultdict(dict)
last_flush = datetime.now(timezone.utc) + BANGKOK_TZ

async def handle_l1(data):
    global last_flush
    symbol = data['s']
    bid_price = float(data['b'])
    bid_qty = float(data['B'])
    ask_price = float(data['a'])
    ask_qty = float(data['A'])

    now = datetime.now(timezone.utc) + BANGKOK_TZ
    ts_floor = now.replace(microsecond=0)

    buffer[symbol] = {
        'bid_price': bid_price,
        'bid_qty': bid_qty,
        'ask_price': ask_price,
        'ask_qty': ask_qty
    }

    if (now - last_flush).total_seconds() >= 1:
        await flush_to_questdb(ts_floor)
        last_flush = now
        buffer.clear()

async def flush_to_questdb(ts):
    try:
        with Sender.from_conf(f"tcp::addr={HOST}:{PORT};") as sender:
            for symbol, l1 in buffer.items():
                if not l1: continue

                sender.row(
                    'book_l1',
                    symbols={'symbol': symbol},
                    columns={
                        'bid_price': l1['bid_price'],
                        'bid_qty': l1['bid_qty'],
                        'ask_price': l1['ask_price'],
                        'ask_qty': l1['ask_qty']
                    },
                    at=ts
                )
            sender.flush()
            print(f"✅ L1 Flushed {len(buffer)} symbols @ {ts} (Bangkok time)")
    except Exception as e:
        print(f"❌ L1 Flush error: {e}")

async def main():
    stream_names = [f"{s.lower()}@bookTicker" for s in SYMBOLS]
    url = f"wss://fstream.binance.com/stream?streams={'/'.join(stream_names)}"

    print(f"🚀 เริ่มดึง L1 (BookTicker) สำหรับ {len(SYMBOLS)} symbols")
    print(f"QuestDB: {HOST}:{PORT}")

    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=10) as ws:
                print("L1 WebSocket connected successfully")
                while True:
                    msg = await ws.recv()
                    data = json.loads(msg)
                    if 'data' in data:
                        await handle_l1(data['data'])
        except Exception as e:
            print(f"L1 WebSocket disconnected: {e}. Reconnecting in 5 seconds...")
            await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(main())
