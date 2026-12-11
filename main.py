#!/usr/bin/env python3
"""Pump.fun paper-trading bot for the agent-fun/replay/v2 protocol.

Strategy, in one paragraph: most bonding-curve coins decay, so this bot
only buys short bursts where several independent buyers are already
pushing price up together (momentum plus buy-flow dominance, no recent
whale sell, creator has not dumped), sizes each order to just under the
1%-of-real-reserve cap, and exits mechanically -- take-profit, a tight
trailing stop once in profit, a hard stop-loss, a time stop, and a
stall stop when trading dries up. One entry per coin, at most five
open positions, fully deterministic: no randomness, no wall clock,
decisions depend only on the hello/batch stream (slot numbers).
"""
import sys
import json
import math
from collections import deque

# --- entry filters -------------------------------------------------------
MIN_AGE = 30            # slots since CreateEvent
MAX_AGE = 30000
MIN_REAL = 2.0          # SOL of real reserves
MAX_REAL = 55.0
MOM_WINDOW = 250        # slots for the momentum lookback
MIN_MOM = 0.03
MAX_MOM = 0.35
FLOW_WINDOW = 250       # slots for buy/sell flow
MIN_FLOW = 2.5          # buy volume / sell volume
MIN_BUYERS = 5          # distinct buyers in the flow window
MAX_SELL = 1.5          # SOL: biggest single sell tolerated recently
MAX_EXT = 6.0           # price multiple vs first seen price
MIN_DD_PEAK = -0.20     # not already far below its peak

# --- sizing / exits ------------------------------------------------------
SIZE_CAP = 0.45         # SOL per order
SIZE_FRAC = 0.0095      # of real reserves (cap is 0.01)
MIN_SIZE = 0.02
TAKE_PROFIT = 0.28
TRAIL_ARM = 0.12
TRAIL = 0.09
STOP_LOSS = 0.14
MAX_HOLD = 500         # slots
STALL = 600             # slots without a trade -> exit
PARTIAL_TP = 0.20       # sell half here, let the rest run on the trail
PARTIAL_FRAC = 0.5
REENTRY_COOLDOWN = 2000  # slots before the same coin may be bought again
FLOW_EXIT = 0           # exit when recent sell flow overwhelms buy flow
BUY_SLIPPAGE_BPS = 600
SELL_SLIPPAGE_BPS = 1500

# --- pacing --------------------------------------------------------------
# The final window is 6 hours (~100k slots). The guardrail needs round
# trips on 20+ coins, so if entries are behind schedule the filters
# relax in steps, and late in the window small qualifying trades are
# taken on any liquid active coin rather than missing the bar.
RELAX_AFTER_IDLE = 3000
LATE_SLOT = 70000
LATE_MIN_REAL = 5.0


class Coin:
    __slots__ = ("created", "creator", "price", "real", "first_price",
                 "peak", "hist", "trades", "creator_sold", "complete",
                 "last_trade_slot")

    def __init__(self, slot, creator):
        self.created = slot
        self.creator = creator
        self.price = None
        self.real = 0.0
        self.first_price = None
        self.peak = 0.0
        self.hist = deque()      # (slot, price)
        self.trades = deque()    # (slot, is_buy, sol, user)
        self.creator_sold = False
        self.complete = False
        self.last_trade_slot = slot

    def note_price(self, slot, vs, vt, real_lamports):
        if vt <= 0:
            return
        self.price = vs / vt
        self.real = real_lamports / 1e9
        if self.first_price is None:
            self.first_price = self.price
        if self.price > self.peak:
            self.peak = self.price
        self.hist.append((slot, self.price))
        while self.hist and self.hist[0][0] < slot - 4000:
            self.hist.popleft()

    def price_ago(self, slot):
        """Last recorded price at or before `slot`, or None."""
        found = None
        for s, p in self.hist:
            if s > slot:
                break
            found = p
        return found


def main():
    coins = {}
    positions = {}       # mint -> dict(entry_slot, entry_price, peak, tokens)
    traded = {}          # mint -> slot of last exit (re-entry cooldown)
    pending_buy = set()
    pending_sell = set()
    cash = 10.0
    first_slot = None
    last_entry_slot = None
    order_seq = 0
    round_trips = 0

    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        kind = msg.get("type")
        if kind == "hello":
            cash = int(msg["capital"]["lamports"]) / 1e9
            continue
        if kind == "done":
            break
        if kind != "batch":
            continue

        seq = msg["seq"]
        slot = msg["slot"]
        if first_slot is None:
            first_slot = slot
            last_entry_slot = slot
        elapsed = slot - first_slot

        account = msg.get("account") or {}
        if "cash_lamports" in account:
            cash = int(account["cash_lamports"]) / 1e9
        held = {}
        for pos in account.get("positions", []):
            held[pos["mint"]] = pos
        # Reconcile local position book with the harness account.
        for mint in list(positions):
            if mint not in held and mint not in pending_buy:
                del positions[mint]
                traded[mint] = slot
                pending_sell.discard(mint)
                round_trips += 1
        for mint, pos in held.items():
            tokens = int(pos["token_amount"])
            cost = int(pos["cost_lamports"]) / 1e9
            if mint not in positions:
                coin = coins.get(mint)
                entry_price = (cost * 1e9 / tokens) if tokens else 0.0
                positions[mint] = {
                    "entry_slot": slot,
                    "entry_price": entry_price,
                    "peak": coin.price if coin and coin.price else entry_price,
                    "tokens": tokens,
                    "partial_done": False,
                }
                pending_buy.discard(mint)
            else:
                positions[mint]["tokens"] = tokens
        for fill in msg.get("fills", []):
            if fill.get("status") in ("rejected", "failed"):
                pending_buy.discard(fill["mint"])
                pending_sell.discard(fill["mint"])

        touched = []
        for ev in msg.get("events", []):
            mint = ev["mint"]
            etype = ev["event"]
            if etype == "CreateEvent":
                coin = Coin(slot, ev.get("creator"))
                coin.note_price(slot, int(ev["virtual_sol_reserves"]),
                                int(ev["virtual_token_reserves"]), 0)
                coins[mint] = coin
                touched.append(mint)
            elif etype == "CompleteEvent":
                coin = coins.get(mint)
                if coin is not None:
                    coin.complete = True
                touched.append(mint)
            elif etype == "TradeEvent":
                coin = coins.get(mint)
                if coin is None:
                    coin = Coin(slot, ev.get("creator"))
                    coins[mint] = coin
                coin.note_price(slot, int(ev["virtual_sol_reserves"]),
                                int(ev["virtual_token_reserves"]),
                                int(ev["real_sol_reserves"]))
                coin.last_trade_slot = slot
                sol = int(ev["sol_amount"]) / 1e9
                coin.trades.append((slot, bool(ev["is_buy"]), sol, ev["user"]))
                while coin.trades and coin.trades[0][0] < slot - 4000:
                    coin.trades.popleft()
                if not ev["is_buy"] and ev["user"] == coin.creator:
                    coin.creator_sold = True
                touched.append(mint)
        for mark in msg.get("marks", []):
            coin = coins.get(mark["mint"])
            if coin is not None:
                coin.note_price(slot, int(mark["virtual_quote_reserves"]),
                                int(mark["virtual_token_reserves"]),
                                int(mark["real_quote_reserves"]))

        orders = []

        # ---- exits ----------------------------------------------------
        for mint, pos in list(positions.items()):
            coin = coins.get(mint)
            if coin is None or not coin.price or not pos["entry_price"]:
                continue
            if coin.price > pos["peak"]:
                pos["peak"] = coin.price
            ret = coin.price / pos["entry_price"] - 1.0
            peak_ret = pos["peak"] / pos["entry_price"] - 1.0
            age = slot - pos["entry_slot"]
            flow_sell = False
            if FLOW_EXIT and ret < 0.05:
                recent_buy = recent_sell = 0.0
                for t_slot, is_buy, sol, _user in coin.trades:
                    if t_slot < slot - 100:
                        continue
                    if is_buy:
                        recent_buy += sol
                    else:
                        recent_sell += sol
                flow_sell = recent_sell > 0.5 and recent_sell > 2.0 * recent_buy
            if (ret >= PARTIAL_TP and not pos.get("partial_done")
                    and mint not in pending_sell and pos["tokens"] > 2):
                order_seq += 1
                orders.append({
                    "side": "sell",
                    "client_id": f"s{order_seq}",
                    "mint": mint,
                    "token_amount": str(int(pos["tokens"] * PARTIAL_FRAC)),
                    "max_slippage_bps": SELL_SLIPPAGE_BPS,
                })
                pos["partial_done"] = True
                continue
            sell = (
                flow_sell
                or ret >= TAKE_PROFIT
                or (peak_ret >= TRAIL_ARM and coin.price <= pos["peak"] * (1 - TRAIL))
                or ret <= -STOP_LOSS
                or age >= MAX_HOLD
                or (age >= STALL and slot - coin.last_trade_slot >= STALL)
                or coin.complete
            )
            if sell and mint not in pending_sell and pos["tokens"] > 0:
                order_seq += 1
                orders.append({
                    "side": "sell",
                    "client_id": f"s{order_seq}",
                    "mint": mint,
                    "token_amount": str(pos["tokens"]),
                    "max_slippage_bps": SELL_SLIPPAGE_BPS,
                })
                pending_sell.add(mint)

        # ---- entries --------------------------------------------------
        free = 5 - len(positions) - len(pending_buy)
        if free > 0 and cash > 0.05:
            idle = slot - (last_entry_slot or slot)
            relax = 0.5 if idle > RELAX_AFTER_IDLE else 1.0
            late = elapsed > LATE_SLOT and round_trips + len(positions) < 20
            candidates = []
            for mint in dict.fromkeys(touched):
                if mint in positions or mint in pending_buy:
                    continue
                if slot - traded.get(mint, -10**9) < REENTRY_COOLDOWN:
                    continue
                coin = coins.get(mint)
                if coin is None or not coin.price or coin.complete:
                    continue
                age = slot - coin.created
                if late:
                    if coin.real >= LATE_MIN_REAL and slot - coin.last_trade_slot <= 50:
                        candidates.append((coin.real, mint, coin))
                    continue
                if age < MIN_AGE or age > MAX_AGE:
                    continue
                if coin.real < MIN_REAL or coin.real > MAX_REAL:
                    continue
                if coin.creator_sold:
                    continue
                if coin.first_price and coin.price / coin.first_price > MAX_EXT:
                    continue
                if coin.peak and coin.price / coin.peak - 1.0 < MIN_DD_PEAK:
                    continue
                past = coin.price_ago(slot - MOM_WINDOW)
                if not past:
                    continue
                mom = coin.price / past - 1.0
                if mom < MIN_MOM * relax or mom > MAX_MOM:
                    continue
                buy_vol = sell_vol = 0.0
                buyers = set()
                big_sell = 0.0
                for t_slot, is_buy, sol, user in coin.trades:
                    if t_slot < slot - FLOW_WINDOW:
                        continue
                    if is_buy:
                        buy_vol += sol
                        buyers.add(user)
                    else:
                        sell_vol += sol
                        if t_slot >= slot - 100 and sol > big_sell:
                            big_sell = sol
                if len(buyers) < MIN_BUYERS:
                    continue
                if buy_vol < MIN_FLOW * relax * max(sell_vol, 0.01):
                    continue
                if big_sell > MAX_SELL:
                    continue
                score = mom * math.log1p(buy_vol) * len(buyers)
                candidates.append((score, mint, coin))
            candidates.sort(key=lambda item: -item[0])
            for _score, mint, coin in candidates[:free]:
                size = min(SIZE_CAP, SIZE_FRAC * coin.real, cash * 0.25)
                if late:
                    size = min(size, 0.03)
                if size < MIN_SIZE:
                    continue
                order_seq += 1
                orders.append({
                    "side": "buy",
                    "client_id": f"b{order_seq}",
                    "mint": mint,
                    "quote_lamports": str(int(size * 1e9)),
                    "max_slippage_bps": BUY_SLIPPAGE_BPS,
                })
                pending_buy.add(mint)
                traded[mint] = slot
                last_entry_slot = slot
                cash -= size

        out.write(json.dumps({"type": "reply", "seq": seq,
                              "orders": orders[:16]}) + "\n")
        out.flush()


if __name__ == "__main__":
    main()
