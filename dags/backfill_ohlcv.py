"""
One-off historical OHLCV backfill into PostgreSQL, using the same fetch + upsert as the
oanda_ohlcv_daily DAG (Pricing.get_history_prices -> OandaDatabase.upsert_history_prices).

OANDA returns at most 5000 candles per request, so the range is fetched in chunks.
Upserts are idempotent: re-running, or overlapping existing data, is safe.

    python backfill_ohlcv.py --from_date 2010-01-01 --to_date 2015-10-01 --dry_run
    python backfill_ohlcv.py --from_date 2010-01-01 --to_date 2015-10-01
    python backfill_ohlcv.py --instruments EUR_USD@GBP_USD --granularities M30@M1 --from_date 2010-01-01 --to_date 2015-10-01
"""

from __future__ import annotations

import argparse
import logging
import time
from datetime import datetime, timedelta

from lib.Helper import GRANULARITY_MINUTES, MT4_DATETIME_FORMAT, string_to_array
from lib.data import OandaDatabase, Pricing

LOG = logging.getLogger("backfill_ohlcv")
MAX_CANDLES_PER_REQUEST = 4500  # OANDA limit is 5000


def chunk_days(granularity: str) -> int:
    bars_per_day = 1440 / int(GRANULARITY_MINUTES[granularity])
    return max(1, int(MAX_CANDLES_PER_REQUEST // bars_per_day))


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill OANDA OHLCV into PostgreSQL")
    parser.add_argument("--instruments", default="EUR_USD", help="Split by @ (format: EUR_USD@GBP_USD)")
    parser.add_argument("--granularities", default="M30", help="Split by @ (format: M30@M1)")
    parser.add_argument("--from_date", required=True, help="Format: YYYY-MM-DD (UTC, inclusive)")
    parser.add_argument("--to_date", required=True, help="Format: YYYY-MM-DD (UTC, exclusive)")
    parser.add_argument("--dry_run", action="store_true", help="Print the chunks, do not fetch")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    start = datetime.fromisoformat(args.from_date)
    end = datetime.fromisoformat(args.to_date)
    pricing = None if args.dry_run else Pricing()
    db = None if args.dry_run else OandaDatabase(load_env=True)

    for instrument in string_to_array(args.instruments):
        for granularity in string_to_array(args.granularities):
            step = timedelta(days=chunk_days(granularity))
            total_rows = 0
            chunk_start = start
            while chunk_start < end:
                chunk_end = min(chunk_start + step, end)
                from_time = chunk_start.strftime(MT4_DATETIME_FORMAT)
                to_time = chunk_end.strftime(MT4_DATETIME_FORMAT)
                if args.dry_run:
                    LOG.info("%s %s %s ~ %s", instrument, granularity, from_time, to_time)
                else:
                    try:
                        prices_df = pricing.get_history_prices(instrument, granularity, from_time, to_time)
                    except IndexError:
                        # No candles in range (holiday, or before the instrument's history starts)
                        LOG.warning("%s %s %s ~ %s: no candles", instrument, granularity, from_time, to_time)
                    else:
                        table, count = db.upsert_history_prices(prices_df, instrument, granularity)
                        total_rows += count
                        LOG.info("%s %s %s ~ %s: %s rows -> %s", instrument, granularity,
                                 from_time, to_time, count, table)
                    time.sleep(0.2)
                chunk_start = chunk_end
            LOG.info("%s %s done: %s rows upserted", instrument, granularity, total_rows)


if __name__ == "__main__":
    main()
