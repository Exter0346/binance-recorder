"""Market data recorder: Binance futures and spot order books, open interest, mark price, and liquidations of three exchanges.

Run it with `python -m recorder`. Importing the package itself loads nothing else, so a user interface can take
recorder.codes and recorder.config without paying for pyarrow and websockets.
"""
