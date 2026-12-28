"""Where things are, the limits of the exchanges, and how the recorder stays inside them.

Standard library only, like codes.py.
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"    # default of --data-dir
PAIRS_FILE = ROOT / "pairs.txt"
FORMAT_FILE = ROOT / "FORMAT.md"

PAIRS_DEFAULT, PAIRS_MAX = 80, 150

FUTURES, SPOT, BYBIT, OKX = "binance_futures", "binance_spot", "bybit_futures", "okx_futures"     # also the folders in data
HOSTS = {FUTURES: "fapi.binance.com", SPOT: "data-api.binance.vision", BYBIT: "api.bybit.com", OKX: "www.okx.com"}
WS_DEPTH = "wss://fstream.binance.com/public/stream"
WS_MARKET = "wss://fstream.binance.com/market/stream"
WS_SPOT = "wss://data-stream.binance.vision/stream"
WS_BYBIT = "wss://stream.bybit.com/v5/public/linear"
WS_OKX = "wss://ws.okx.com:443/ws/v5/public"

# ------------------------------------------------------------------------------------------------ connections
PAIRS_PER_CONN = 10
ROTATE_S = 23 * 3600        # Binance drops a connection after 24 h: replace it earlier, without a gap
ROTATE_STEP_S = 300         # connections are not replaced all at once but this far apart
SILENCE_S = 30              # complete silence on an order book connection: reconnect
PING_TIMEOUT_S, LIQ_PING_TIMEOUT_S = 60, 180
ACK_S = 15                  # the exchange has not confirmed the subscription: reconnect
PAIR_SILENCE_S = 120        # one pair is silent on a live connection: replace it like in a planned rotation, without a gap
LIQ_SILENCE_S = 600         # the same for the liquidations of the whole market
HEAL_EVERY_S = 600          # not more often than this. A pair for which it changed nothing: half as often each time,
HEAL_MAX_S = 3600           # down to once in HEAL_MAX_S
LAG_S = 5                   # the data of an order book connection is late by more than this: open a replacement
LAG_HOLD_S = 3              # if that lasts longer than this
LAG_EVERY_S, LAG_EVERY_MAX_S = 120, 3600        # such a replacement of one connection: not more often, and half as often each time
SWAPS_MAX = 2               # replacements for lateness do not start while this many connections are being replaced
SWAP_MAX_S = 600            # how long the old and the new connection may run together
HELD_MAX = 30_000           # events of the new connection waiting for the old one to catch up (about 700 bytes each)
SURE_MS = 1000              # the old connection has delivered all that preceded the new one once it is this far past its start
OFFLINE_S = 15              # no changes for any pair: consider ourselves offline
RETRY_MAX_S = 5
EXTRA_CONNECT_MAX_S = 15    # additional sources: do not hammer an exchange that is down
EXTRA_RETRY_MAX_S = 60      # the same for their failed tasks and instrument lists
CONNECTS_PER_5MIN = 200     # the exchange allows 300 connections per 5 minutes from one address

# ------------------------------------------------------------------------------------------------ REST
SNAP_EVERY_S = 900
SNAP_NARROW, SNAP_NARROW_EVERY_S = 0.01, 120    # 1000 levels of BTC are only ±0.25 % of the price, which leaves that band sooner
                                                # than in 15 minutes: pairs with a band under 1 % need snapshots more often
SNAP_WEIGHT = 20
REST_WEIGHT_MIN = 600       # snapshots and service requests; open interest adds up to 200 (800 at most in total)
IP_WEIGHT_PAUSE = 1200      # the address as a whole used more than this in a minute: wait (the exchange allows 2400)

SPOT_DEEP = {"BTCUSDT", "ETHUSDT"}      # 1000 levels are only ±0.5 and ±1.2 % of the price here, 5000 are ±2.3 % and more;
                                        # the others checked have at least ±10 % with 1000
SPOT_WEIGHT = {1000: 50, 5000: 250}
SPOT_WEIGHT_MIN, SPOT_IP_WEIGHT_PAUSE = 2400, 4000      # spot allows 6000 per minute, separately from futures
SPOT_WAIT_S = 240           # spot starts when the futures books are complete, but not later than this

REF_EVERY_S = {FUTURES: 3600, SPOT: 10 ** 9, BYBIT: 600, OKX: 600}      # instrument lists; all of them also once a day
REF_RETRY_S = 60            # the disk did not take an instrument list: try again
OFFSET_EVERY_S = 600
RTT_HISTORY = 12            # clock measurements to compare a new one with: about two hours of them

# ------------------------------------------------------------------------------------------------ Bybit and OKX
PING_EVERY_S = 20           # they expect a ping of ours; the answer shows that a quiet stream is alive
PONG_SILENCE_S = 60
EXTRA_LIQ_SILENCE_S = 1800  # not a single liquidation on the whole exchange: replace the connections just in case
BYBIT_ARGS_MAX = 20_000     # the exchange accepts up to 21,000 characters of topics per connection
REJECTS_MAX = 20            # this many bad topics in a row are fixed on the fly, after that a new connection
BAN_S = 3600                # a rejected topic is tried again in an hour
SAME_PRICE = 0.03           # a Binance pair and a foreign contract are the same coin if name and price agree (this closely)

# ------------------------------------------------------------------------------------------------ supervisor
RESTART_MIN_S, RESTART_MAX_S = 5, 60    # pause before the recorder is started again: twice as long each time, up to the maximum
RESTART_RESET_S = 600       # it has worked for this long: the next pause is the shortest one again

# ------------------------------------------------------------------------------------------------ disk
EVENTS_MAX = 1000           # identical events per hour from an additional source (unparsed messages: from any); the rest are only counted
FLUSH_S = 5                 # every 5 s events become compact tables; a file is written once a minute
BACKLOG_MAX = {FUTURES: 100_000, SPOT: 100_000}     # book events queued for the disk: at least 3 minutes of the stream or two
                                                    # replacements of HELD_MAX at once; more means the disk hangs
UNSAVED_MAX = {FUTURES: 10 ** 9, SPOT: 3 * 10 ** 8}     # bytes of finished tables the disk does not accept
LIQ_BACKLOG_MAX = 20_000    # liquidation rows of an additional source waiting for the disk
SAVE_MAX_S = 180            # rows keep coming but no file has appeared for this long: report "not being saved", whatever the cause
STOP_FREE_GB = 30
WARN_FREE_GB = 60
GB = 2 ** 30

# ------------------------------------------------------------------------------------------------ pairs.txt
SEED_PAIRS = """BTCUSDT ETHUSDT SOLUSDT XRPUSDT DOGEUSDT BNBUSDT ZECUSDT 1000PEPEUSDT NEARUSDT HYPEUSDT ENAUSDT SUIUSDT WLDUSDT
ADAUSDT LINKUSDT UNIUSDT AVAXUSDT AAVEUSDT PUMPUSDT INJUSDT QUSDT STRKUSDT MAGMAUSDT AGTUSDT DASHUSDT BIGTIMEUSDT MANTRAUSDT
AKEUSDT LABUSDT SIRENUSDT EVAAUSDT BTWUSDT BULLAUSDT SKYAIUSDT IDOLUSDT JCTUSDT BLESSUSDT INITUSDT LITUSDT ARIAUSDT NVDAUSDT
TSLAUSDT AMDUSDT MUUSDT SNDKUSDT MRVLUSDT INTCUSDT MSTRUSDT CRCLUSDT SKHYNIXUSDT""".split()
PAIRS_HEADER = """# Pairs to record: one per line, everything after # is ignored.
# The recorder takes as many of them, in this order, as it was told to. Edit at any time:
# the new list takes effect at the next start.
"""
