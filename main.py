print("Binance RSI Alert Bot is starting...")

import asyncio
import json
import os
import time

import aiohttp

BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]

BASE_URL = "https://fapi.binance.com"
WS_URL = "wss://fstream.binance.com/stream?streams="
INTERVAL = "5m"
RSI_LENGTH = 14
RSI_LEVEL = 7.0
BATCH_SIZE = 40

states = {}
alerted_candles = set()


def calculate_history(closes):
    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]

    if len(changes) < RSI_LENGTH:
        return None

    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    avg_gain = sum(gains[:RSI_LENGTH]) / RSI_LENGTH
    avg_loss = sum(losses[:RSI_LENGTH]) / RSI_LENGTH

    for i in range(RSI_LENGTH, len(changes)):
        avg_gain = (
            avg_gain * (RSI_LENGTH - 1) + gains[i]
        ) / RSI_LENGTH

        avg_loss = (
            avg_loss * (RSI_LENGTH - 1) + losses[i]
        ) / RSI_LENGTH

    return {
        "last_close": closes[-1],
        "avg_gain": avg_gain,
        "avg_loss": avg_loss,
    }


def get_rsi(avg_gain, avg_loss):
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def live_rsi(state, current_price):
    change = current_price - state["last_close"]

    gain = max(change, 0)
    loss = max(-change, 0)

    avg_gain = (
        state["avg_gain"] * (RSI_LENGTH - 1) + gain
    ) / RSI_LENGTH

    avg_loss = (
        state["avg_loss"] * (RSI_LENGTH - 1) + loss
    ) / RSI_LENGTH

    return get_rsi(avg_gain, avg_loss)


async def send_telegram(session, message):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        async with session.post(
            url,
            json={"chat_id": CHAT_ID, "text": message},
            timeout=aiohttp.ClientTimeout(total=15),
        ) as response:
            if response.status != 200:
                print("Telegram error:", await response.text())
    except Exception as error:
        print("Telegram sending error:", error)


async def get_symbols(session):
    url = f"{BASE_URL}/fapi/v1/exchangeInfo"

    async with session.get(url) as response:
        response.raise_for_status()
        data = await response.json()

    return [
        item["symbol"]
        for item in data["symbols"]
        if item["status"] == "TRADING"
        and item["contractType"] == "PERPETUAL"
        and item["quoteAsset"] == "USDT"
    ]


async def load_history(session, symbol, semaphore):
    async with semaphore:
        try:
            url = f"{BASE_URL}/fapi/v1/klines"
            params = {
                "symbol": symbol,
                "interval": INTERVAL,
                "limit": 100,
            }

            async with session.get(
                url, params=params
            ) as response:
                response.raise_for_status()
                rows = await response.json()

            now_ms = int(time.time() * 1000)

            closed = [
                row for row in rows
                if int(row[6]) < now_ms
            ]

            closes = [float(row[4]) for row in closed]

            state = calculate_history(closes)

            if state is not None:
                states[symbol] = state

        except Exception as error:
            print(f"History error {symbol}: {error}")


async def process_kline(session, symbol, kline):
    state = states.get(symbol)

    if state is None:
        return

    candle_id = int(kline["t"])
    price = float(kline["c"])

    current_rsi = live_rsi(state, price)

    if "previous_rsi" not in state:
        state["previous_rsi"] = get_rsi(
            state["avg_gain"], state["avg_loss"]
        )

    previous_rsi = state["previous_rsi"]

    if (
        previous_rsi > RSI_LEVEL
        and current_rsi <= RSI_LEVEL
        and candle_id not in alerted_candles
    ):
        alerted_candles.add(candle_id)

        message = (
            "🚨 BINANCE FUTURES RSI ALERT\n\n"
            f"Coin: {symbol}\n"
            f"Timeframe: {INTERVAL}\n"
            f"RSI Length: {RSI_LENGTH}\n"
            f"Previous RSI: {previous_rsi:.2f}\n"
            f"Current RSI: {current_rsi:.2f}\n"
            f"Trigger: RSI crossed below {RSI_LEVEL}\n\n"
            "⚠️ Live candle signal - provisional."
        )

        await send_telegram(session, message)
        print(message)

    state["previous_rsi"] = current_rsi

    # Update Wilder RSI averages only when candle closes.
    if kline["x"]:
        change = price - state["last_close"]

        gain = max(change, 0)
        loss = max(-change, 0)

        state["avg_gain"] = (
            state["avg_gain"] * (RSI_LENGTH - 1) + gain
        ) / RSI_LENGTH

        state["avg_loss"] = (
            state["avg_loss"] * (RSI_LENGTH - 1) + loss
        ) / RSI_LENGTH

        state["last_close"] = price


async def websocket_worker(session, symbols):
    streams = "/".join(
        f"{symbol.lower()}@kline_{INTERVAL}"
        for symbol in symbols
    )

    url = WS_URL + streams

    while True:
        try:
            print(f"Connecting WebSocket for {len(symbols)} pairs")

            async with session.ws_connect(
                url, heartbeat=30
            ) as ws:

                async for message in ws:
                    if message.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(message.data)
                        payload = data.get("data", {})

                        if payload.get("e") == "kline":
                            await process_kline(
                                session,
                                payload["s"],
                                payload["k"],
                            )

                    elif message.type in (
                        aiohttp.WSMsgType.ERROR,
                        aiohttp.WSMsgType.CLOSED,
                    ):
                        break

        except Exception as error:
            print("WebSocket reconnect:", error)

        await asyncio.sleep(5)


async def main():
    connector = aiohttp.TCPConnector(limit=100)

    async with aiohttp.ClientSession(
        connector=connector
    ) as session:

        print("Loading Binance USDT perpetual pairs...")

        symbols = await get_symbols(session)

        semaphore = asyncio.Semaphore(8)

        await asyncio.gather(*[
            load_history(session, symbol, semaphore)
            for symbol in symbols
        ])

        active_symbols = [
            symbol for symbol in symbols
            if symbol in states
        ]

        print(
            f"Monitoring {len(active_symbols)} pairs "
            f"on {INTERVAL}, RSI({RSI_LENGTH})"
        )

        await send_telegram(
            session,
            "✅ Binance RSI Alert Bot started!\n"
            f"Monitoring {len(active_symbols)} USDT "
            "perpetual pairs.\n"
            "Timeframe: 5m | RSI: 14 | Level: 7"
        )

        batches = [
            active_symbols[i:i + BATCH_SIZE]
            for i in range(0, len(active_symbols), BATCH_SIZE)
        ]

        await asyncio.gather(*[
            websocket_worker(session, batch)
            for batch in batches
        ])


if __name__ == "__main__":
    asyncio.run(main())

import asyncio
import json
import os
import time

import aiohttp

BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]

BASE_URL = "https://fapi.binance.com"
WS_URL = "wss://fstream.binance.com/stream?streams="
INTERVAL = "5m"
RSI_LENGTH = 14
RSI_LEVEL = 7.0
BATCH_SIZE = 40

states = {}
alerted_candles = set()


def calculate_history(closes):
    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]

    if len(changes) < RSI_LENGTH:
        return None

    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    avg_gain = sum(gains[:RSI_LENGTH]) / RSI_LENGTH
    avg_loss = sum(losses[:RSI_LENGTH]) / RSI_LENGTH

    for i in range(RSI_LENGTH, len(changes)):
        avg_gain = (
            avg_gain * (RSI_LENGTH - 1) + gains[i]
        ) / RSI_LENGTH

        avg_loss = (
            avg_loss * (RSI_LENGTH - 1) + losses[i]
        ) / RSI_LENGTH

    return {
        "last_close": closes[-1],
        "avg_gain": avg_gain,
        "avg_loss": avg_loss,
    }


def get_rsi(avg_gain, avg_loss):
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def live_rsi(state, current_price):
    change = current_price - state["last_close"]

    gain = max(change, 0)
    loss = max(-change, 0)

    avg_gain = (
        state["avg_gain"] * (RSI_LENGTH - 1) + gain
    ) / RSI_LENGTH

    avg_loss = (
        state["avg_loss"] * (RSI_LENGTH - 1) + loss
    ) / RSI_LENGTH

    return get_rsi(avg_gain, avg_loss)


async def send_telegram(session, message):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        async with session.post(
            url,
            json={"chat_id": CHAT_ID, "text": message},
            timeout=aiohttp.ClientTimeout(total=15),
        ) as response:
            if response.status != 200:
                print("Telegram error:", await response.text())
    except Exception as error:
        print("Telegram sending error:", error)


async def get_symbols(session):
    url = f"{BASE_URL}/fapi/v1/exchangeInfo"

    async with session.get(url) as response:
        response.raise_for_status()
        data = await response.json()

    return [
        item["symbol"]
        for item in data["symbols"]
        if item["status"] == "TRADING"
        and item["contractType"] == "PERPETUAL"
        and item["quoteAsset"] == "USDT"
    ]


async def load_history(session, symbol, semaphore):
    async with semaphore:
        try:
            url = f"{BASE_URL}/fapi/v1/klines"
            params = {
                "symbol": symbol,
                "interval": INTERVAL,
                "limit": 100,
            }

            async with session.get(
                url, params=params
            ) as response:
                response.raise_for_status()
                rows = await response.json()

            now_ms = int(time.time() * 1000)

            closed = [
                row for row in rows
                if int(row[6]) < now_ms
            ]

            closes = [float(row[4]) for row in closed]

            state = calculate_history(closes)

            if state is not None:
                states[symbol] = state

        except Exception as error:
            print(f"History error {symbol}: {error}")


async def process_kline(session, symbol, kline):
    state = states.get(symbol)

    if state is None:
        return

    candle_id = int(kline["t"])
    price = float(kline["c"])

    current_rsi = live_rsi(state, price)

    if "previous_rsi" not in state:
        state["previous_rsi"] = get_rsi(
            state["avg_gain"], state["avg_loss"]
        )

    previous_rsi = state["previous_rsi"]

    if (
        previous_rsi > RSI_LEVEL
        and current_rsi <= RSI_LEVEL
        and candle_id not in alerted_candles
    ):
        alerted_candles.add(candle_id)

        message = (
            "🚨 BINANCE FUTURES RSI ALERT\n\n"
            f"Coin: {symbol}\n"
            f"Timeframe: {INTERVAL}\n"
            f"RSI Length: {RSI_LENGTH}\n"
            f"Previous RSI: {previous_rsi:.2f}\n"
            f"Current RSI: {current_rsi:.2f}\n"
            f"Trigger: RSI crossed below {RSI_LEVEL}\n\n"
            "⚠️ Live candle signal - provisional."
        )

        await send_telegram(session, message)
        print(message)

    state["previous_rsi"] = current_rsi

    # Update Wilder RSI averages only when candle closes.
    if kline["x"]:
        change = price - state["last_close"]

        gain = max(change, 0)
        loss = max(-change, 0)

        state["avg_gain"] = (
            state["avg_gain"] * (RSI_LENGTH - 1) + gain
        ) / RSI_LENGTH

        state["avg_loss"] = (
            state["avg_loss"] * (RSI_LENGTH - 1) + loss
        ) / RSI_LENGTH

        state["last_close"] = price


async def websocket_worker(session, symbols):
    streams = "/".join(
        f"{symbol.lower()}@kline_{INTERVAL}"
        for symbol in symbols
    )

    url = WS_URL + streams

    while True:
        try:
            print(f"Connecting WebSocket for {len(symbols)} pairs")

            async with session.ws_connect(
                url, heartbeat=30
            ) as ws:

                async for message in ws:
                    if message.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(message.data)
                        payload = data.get("data", {})

                        if payload.get("e") == "kline":
                            await process_kline(
                                session,
                                payload["s"],
                                payload["k"],
                            )

                    elif message.type in (
                        aiohttp.WSMsgType.ERROR,
                        aiohttp.WSMsgType.CLOSED,
                    ):
                        break

        except Exception as error:
            print("WebSocket reconnect:", error)

        await asyncio.sleep(5)


async def main():
    connector = aiohttp.TCPConnector(limit=100)

    async with aiohttp.ClientSession(
        connector=connector
    ) as session:

        print("Loading Binance USDT perpetual pairs...")

        symbols = await get_symbols(session)

        semaphore = asyncio.Semaphore(8)

        await asyncio.gather(*[
            load_history(session, symbol, semaphore)
            for symbol in symbols
        ])

        active_symbols = [
            symbol for symbol in symbols
            if symbol in states
        ]

        print(
            f"Monitoring {len(active_symbols)} pairs "
            f"on {INTERVAL}, RSI({RSI_LENGTH})"
        )

        await send_telegram(
            session,
            "✅ Binance RSI Alert Bot started!\n"
            f"Monitoring {len(active_symbols)} USDT "
            "perpetual pairs.\n"
            "Timeframe: 5m | RSI: 14 | Level: 7"
        )

        batches = [
            active_symbols[i:i + BATCH_SIZE]
            for i in range(0, len(active_symbols), BATCH_SIZE)
        ]

        await asyncio.gather(*[
            websocket_worker(session, batch)
            for batch in batches
        ])


if __name__ == "__main__":
    asyncio.run(main())
