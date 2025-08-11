import psycopg2
import psycopg2.extras

# 2. METADATA TO INSERT
# To add new data, simply add a new dictionary to the appropriate list below.

SOURCE_DATA = [
    {'source_name': 'HYBLOCK', 'base_url': 'http://ec2-54-65-253-74.ap-northeast-1.compute.amazonaws.com/hyblock/v1'},
    {'source_name': 'COINGLASS', 'base_url': 'http://ec2-54-65-253-74.ap-northeast-1.compute.amazonaws.com/coinglass/api'},
    {'source_name': 'GLASSNODE', 'base_url': 'http://ec2-54-65-253-74.ap-northeast-1.compute.amazonaws.com/glassnode/v1/metrics'}
]

CATEGORY_DATA = [
    {'category_name': 'Orderbook'},
    {'category_name': 'Options'},
    {'category_name': 'Orderflow'},
    {'category_name': 'Open Interest'},
    {'category_name': 'Liquidity'},
    {'category_name': 'Funding Rate'},
    {'category_name': 'Longs and Shorts'},
    {'category_name': 'Sentiment'},
    {'category_name': 'Profile Tool'},
    {'category_name': 'Whale Positions'},
    {'category_name': 'Taker Buy/Sell'},
    {'category_name': 'On-Chain'},
    {'category_name': 'ETF'},
    {'category_name': 'Indic'},
    {'category_name': 'Addresses'},
    {'category_name': 'Bridges'},
    {'category_name': 'Blockchain'},
    {'category_name': 'Breakdowns'},
    {'category_name': 'DeFi'},
    {'category_name': 'Derivatives'},
    {'category_name': 'Distribution'},
    {'category_name': 'Entities'},
    {'category_name': 'ETH 2.0'},
    {'category_name': 'Fees'},
    {'category_name': 'Indicators'},
    {'category_name': 'Institutions'},
    {'category_name': 'Lightning'},
    {'category_name': 'Market'},
    {'category_name': 'Mempool'},
    {'category_name': 'Mining'},
    {'category_name': 'Point-In-Time'},
    {'category_name': 'Protocols'},
    {'category_name': 'Signals'},
    {'category_name': 'Supply'},
    {'category_name': 'Transactions'},

]

ASSET_DATA = [
    {'symbol': 'BTC', 'name': 'Bitcoin'},
    {'symbol': 'ETH', 'name': 'Ethereum'},
    {'symbol': 'XRP', 'name': 'XRP'},
    {'symbol': 'SOL', 'name': 'Solana'},
    {'symbol': 'DOGE', 'name': 'Dogecoin'},
    {'symbol': 'USDT', 'name': 'TETHER'},
    {'symbol': 'BNB', 'name': 'BNB'},
    {'symbol': 'USDC', 'name': 'USDC'},
    {'symbol': 'TRX', 'name': 'TRON'},
    {'symbol': 'ADA', 'name': 'Cardano'},
    {'symbol': 'HYPE', 'name': 'Hyperliquid'}
]

EXCHANGE_DATA = [
    {'exchange_name': 'Aggregated'},
    {'exchange_name': 'Binance'},
    {'exchange_name': 'Bybit'},
    {'exchange_name': 'Coinbase Exchange'},
    {'exchange_name': 'OKX'},
    {'exchange_name': 'Huobi'},
    {'exchange_name': 'Bitmex'}

]

RESOLUTION_DATA = [
    {'resolution': '1m', 'expected_row_per_day': 1440, 'duration_seconds': 60},
    {'resolution': '3m', 'expected_row_per_day': 480,  'duration_seconds': 180},
    {'resolution': '5m', 'expected_row_per_day': 288,  'duration_seconds': 300},
    {'resolution': '15m','expected_row_per_day': 96,   'duration_seconds': 900},
    {'resolution': '30m','expected_row_per_day': 48,   'duration_seconds': 1800},
    {'resolution': '1h', 'expected_row_per_day': 24,   'duration_seconds': 3600},
    {'resolution': '4h', 'expected_row_per_day': 6,    'duration_seconds': 14400},
    {'resolution': '6h', 'expected_row_per_day': 4,    'duration_seconds': 21600},
    {'resolution': '8h', 'expected_row_per_day': 3,    'duration_seconds': 28800},
    {'resolution': '12h','expected_row_per_day': 2,    'duration_seconds': 43200},
    {'resolution': '1d', 'expected_row_per_day': 1,    'duration_seconds': 86400},
    {'resolution': '1w', 'expected_row_per_day': 1/7,  'duration_seconds': 604800},
]


def batch_insert(conn, table_name, data, conflict_cols):
    if not data:
        return
    
    cur = conn.cursor()

    # Normalize to list of column names
    cols = list(data[0].keys())
    vals = [[d[col] for col in cols] for d in data]

    sql = f"""
        INSERT INTO {table_name} ({conflict_cols})
        VALUES %s
        ON CONFLICT ({conflict_cols}) DO NOTHING;
    """
    
    psycopg2.extras.execute_values(cur, sql, vals)
    conn.commit()

def reset_sequence(conn, table_name: str, column_name: str):
    with conn.cursor() as cur:
        # Check if table has any data
        cur.execute(f"SELECT COUNT(*) FROM public.{table_name};")
        count = cur.fetchone()[0]

        if count == 0:
            # Reset sequence to 1 if table is empty
            cur.execute(f"""
                SELECT setval(
                    pg_get_serial_sequence('public.{table_name}', '{column_name}'),
                    1, false
                );
            """)
            print(f"🔁 Sequence for {table_name}.{column_name} reset to 1 (empty table).")
        else:
            # Align sequence to current MAX(id)
            cur.execute(f"""
                SELECT setval(
                    pg_get_serial_sequence('public.{table_name}', '{column_name}'),
                    (SELECT MAX({column_name}) FROM public.{table_name}),
                    true
                );
            """)
            print(f"🔁 Sequence for {table_name}.{column_name} aligned to MAX({column_name}).")
        conn.commit()


def reset_all_sequences(conn):
    tables = [
        ('metric', 'metric_id'),
        ('asset', 'asset_id'),
        ('exchange', 'exchange_id'),
        ('source', 'source_id'),
        ('resolution', 'resolution_id'),
        ('category', 'category_id')
    ]

    for table, column in tables:
        reset_sequence(conn, table, column)