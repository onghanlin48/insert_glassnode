import pandas as pd
import uuid

import json
import binascii

from psycopg2.extras import Json

from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode
from dateutil.relativedelta import relativedelta

from rate_limit import fetch_with_retries

DEFAULT_TIMEOUT = 30
source_id = 0
base_url = None
CATEGORY = None
METRIC_NAME = None
is_mf = False
RUN_ID = None

METRIC_ID = 0

factors_require_from_to_exchange_param = [
    'transfers_between_exchanges_count_pit',
    'transfers_volume_between_exchanges_sum_pit'
]

def run_ingestion(conn,param,metric,source,all_asset,start,end,missing_param):

    #convert to unix
    s = int(pd.to_datetime(start).tz_localize('UTC').timestamp())
    u = int((pd.to_datetime(end) + timedelta(days=1)).tz_localize('UTC').timestamp())

    #call the global val need to change the value
    global source_id,base_url,CATEGORY,METRIC_NAME,RUN_ID

    source_id = source[0][0]
    base_url = source[0][1] + metric
    
    RUN_ID = None

    #"/addresses/count" to category = "addresses" and metric_name = "count"
    parts = metric.strip('/').split('/')
    CATEGORY = parts[0]
    METRIC_NAME = parts[1] 

    #idetify the require parameter 
    parameters = param['parameters']

    #check the timerange is available or no
    if param.get('timerange'):
        #check date in range or not , if not change to the min or max value
        s,u = check_date_in_range(s,u,param['timerange'])
    
    #check the parametes is available or not
    if not check_param_valid(parameters,missing_param):
        return False
    else:
        if parameters.get('a') == None:
            parameters = missing_param
    
    #default the miner
    if parameters.get('miner') :
        parameters['miner'] = 'aggregated'
    
    #save start date and end date to the parameter
    parameters['s'] = s
    parameters['u'] = u

    #filter the asset 
    parameters['a'] = [symbol for symbol in parameters['a'] if symbol in all_asset]
    check = True
    #start run asset
    for a in parameters['a']:
        #start run resolution
        for i in parameters['i']:
            #start run currency
            for c in parameters['c']:

                #if parameter have the e 
                if parameters.get('e'):
                    #if have value on factore
                    if METRIC_NAME in factors_require_from_to_exchange_param:
                        parameters['e'] = 'binance'
                    else:
                        if 'aggregated' in parameters['e'] :
                            #if no just set default
                            parameters['e'] = 'aggregated'
                        else :
                            check = False
                elif parameters.get('to_exchange'):
                    print(f"Skip for the {METRIC_NAME} first!")
                    return False
                

                if check:
                    main(conn,a,i,c,parameters)
                else :
                    for e in parameters['e']:
                        copy_param = parameters
                        copy_param['e'] = e
                        main(conn,a,i,c,copy_param)
            
    return True

def main(conn,a,i,c,parameters):
    # save in new parameter
    new_param = {
        'a' : a,
        'i' : i,
        'c' : c,
        'u' : None,
        's' : parameters['s'],
        'e' : parameters['e'] if parameters.get('e') is not None else None,
        'miner' : parameters['miner'] if parameters.get('miner') is not None else None,
        'f' : 'json',
        'timestamp_format' : 'unix'
    }
    
    # remove value None
    new_param = {key: value for key, value in new_param.items() if value is not None}
    
    #get all id and save in ids
    ids = get_db_ids(conn,new_param)

    metric_available = False

    global METRIC_ID
    METRIC_ID = 0

    if check_metric_available(conn,ids,new_param):
        metric_available = True
        ids['metric_id'] = check_metric_available(conn,ids,new_param)

        if check_value_available(conn,ids['metric_id']):
            if check_date_value_available(conn,parameters['s'],ids['metric_id']):
                print(f'Skip {METRIC_NAME} : done')
                return
            else:
                new_param['s'] = call_date(conn,new_param['s'],ids['metric_id']) + ids['duration_seconds']
            
    if new_param['i'] == '10m' or new_param['i'] == '1m':
        start_ts = new_param['s']

        current_dt = datetime.fromtimestamp(start_ts, tz=timezone.utc)
        now = datetime.now(timezone.utc)

        while current_dt < now:
            new_param['s'] = int(current_dt.timestamp())
            current_dt += relativedelta(months=6)
            
            new_param['u'] = int(min(current_dt, now).timestamp())
            print(new_param['u'])

            final_run(conn,new_param,ids,metric_available)
    
    else:
        final_run(conn,new_param,ids,metric_available)

def final_run(conn,new_param,ids,metric_available):
    print(ids)
    global is_mf,METRIC_ID

    data_json = get_data(new_param)
    if data_json == None:
        return

    check_valid,is_mf = check_is_mf(data_json)

    if not check_valid:
        return

    if not metric_available:
        ids['metric_id'] = get_or_create_metric(conn,ids,new_param)
        if ids['metric_id'] != None:
            METRIC_ID = ids['metric_id']

    if ids['metric_id'] == None:
        if METRIC_ID == 0:
            print(f"Error for Database cannot get metric_id {METRIC_NAME}")
            return False
        else:
            ids['metric_id'] = METRIC_ID
    
    run_id=uuid.uuid4()


    data_param=[]
    start = 0
    end = 0
    table = 'crypto_multidim_data' if is_mf else 'crypto_data'
    sql = f"""
    INSERT INTO public.{table}(ts, metric_id, asset_id, exchange_id, value,load_job_id)
    VALUES (%s, %s, %s, %s, %s,%s)
    ON CONFLICT (ts, metric_id, asset_id, exchange_id, value) DO NOTHING
    """

    with conn.cursor() as cursor:
        for r in data_json:
            if len(r) == 2:
                value = filter_fields(r,True)
            elif len(r) >= 3:
                value = filter_fields(r,False)
            
            if  value == None:
                continue
            ts = unix_to_gmt_date(r['t'])
            params = (ts, ids['metric_id'], ids['asset_id'],ids['exchange_id'] ,value,str(run_id))
            cursor.execute(sql, params)
            if cursor.rowcount != 0:
                data_param.append(r)
                if start == 0:
                    start = ts
                if end == 0 or end <= ts:
                    end = ts

    if data_param != []:
        crc32_sum = None

        b = b"".join(json.dumps(r, sort_keys=True).encode() for r in data_param)
        crc32_sum = format(binascii.crc32(b) & 0xFFFFFFFF, "08x")
        
        # Audit log
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO audit.ingest_run
                    (run_id, metric_id, period_start, period_end, rows_loaded, crc32_sum, loaded_at, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, 'success');
            """, (
                str(run_id),
                ids['metric_id'],
                start,
                end,
                len(data_param),
                crc32_sum,
                datetime.now(timezone.utc)
            ))

        conn.commit()
        print(f"   ✓ rows_loaded={len(data_param)} for {METRIC_NAME} ({new_param})")

def insert_data(conn, data_json,ids,run_id):
    data_param=[]
    start = 0
    end = 0
    table = 'crypto_multidim_data' if is_mf else 'crypto_data'
    sql = f"""
    INSERT INTO public.{table}(ts, metric_id, asset_id, exchange_id, value,load_job_id)
    VALUES (%s, %s, %s, %s, %s,%s)
    ON CONFLICT (ts, metric_id, asset_id, exchange_id, value) DO NOTHING
    """

    with conn.cursor() as cursor:
        for r in data_json:
            if len(r) == 2:
                value = filter_fields(r,True)
            elif len(r) >= 3:
                value = filter_fields(r,False)
            
            if  value == None:
                continue
            ts = unix_to_gmt_date(r['t'])
            params = (ts, ids['metric_id'], ids['asset_id'],ids['exchange_id'] ,value,str(run_id))
            cursor.execute(sql, params)
            if cursor.rowcount != 0:
                data_param.append(r)
                if start == 0:
                    start = ts
                if end == 0 or end <= ts:
                    end = ts
    conn.commit()
    return start,end,data_param

def filter_fields(item,check):
    filtered = {}
    for key, value in item.items():
        if key != 't':
            if check :
                    filtered = value
            else :
                filtered[key] = value

    if is_mf :
        return Json(filtered)
    return filtered

def check_is_mf(data):
    if data != []:
        if data[0].get("v") or data[0].get("v") == 0:
            return True,False
        elif data[0].get("o"):
            return True,True
        else:
            return True,True
    else:
        return False,False
    
def get_data(params):
    
    try:
        resp = fetch_with_retries(base_url,params=params, timeout=DEFAULT_TIMEOUT)
    except Exception as e:
        print(f"⚠️ Sample fetch failed {METRIC_NAME}@{params}: {e}")
        return None
    payload = resp.json()

    return payload

def check_date_value_available(conn,start,id):
    start_date = unix_to_gmt_date(start)
    yesterday = datetime.today() - timedelta(days=1)
    yesterday = yesterday.strftime("%Y-%m-%d")

    with conn.cursor() as cur:

        cur.execute(
                    "SELECT * FROM audit.ingest_run WHERE metric_id = %s and period_start <= %s;",
                    (id,start_date)
                )
        result = cur.fetchone()

        cur.execute(
            "SELECT * FROM audit.ingest_run WHERE metric_id = %s and period_end >= %s;",
            (id,yesterday)
        )
        result_end = cur.fetchone()
        if result_end and result:
            conn.commit()
            return True
     
    return False

def call_date(conn, start, id):

    start_date = unix_to_gmt_date(start)
    start_date = datetime.strptime(start_date, "%Y-%m-%d %H:%M:%S")
    start_date = start_date.replace(tzinfo=timezone(timedelta(hours=8)))

    with conn.cursor() as cur: 
        cur.execute(
            "SELECT * FROM audit.ingest_run WHERE metric_id = %s;",
            (id,)
        )
        results = cur.fetchall()
        conn.commit()
        for row in results:
            row_date = row[3]
            if start_date <= row_date:
                start_date = row_date

    ts_utc = pd.to_datetime(start_date).tz_convert('UTC')
    ts_unix = int(ts_utc.timestamp())

    return ts_unix

def check_value_available(conn,metric_id):
    try:
        with conn.cursor() as cur:
            # fallback to get existing one
            cur.execute(
                f"SELECT run_id FROM audit.ingest_run WHERE metric_id={metric_id};"
            )
            result = cur.fetchone()
            if result :
                conn.commit()
                global RUN_ID
                RUN_ID = result[0]
                return True
            return False
    except Exception as e:
        print(f"Error inserting data: {e}")
        conn.rollback()  # Rollback in case of error
        return False

def check_metric_available(conn,ids,param):
    try:
        with conn.cursor() as cur:
            # fallback to get existing one
            cur.execute(
                "SELECT metric_id FROM metric WHERE metric=%s AND asset_id=%s AND exchange_id=%s AND source_id=%s AND resolution_id=%s AND unit=%s;",
                (f"/{METRIC_NAME}", ids['asset_id'], ids['exchange_id'], source_id, ids['resolution_id'],param['c'])
            )
            mid = cur.fetchone()
            if mid :
                conn.commit()
                return mid[0]
            else:
                conn.commit()
                return False
    except Exception as e:
        print(f"Error inserting data: {e}")
        conn.rollback()
        return None

def check_param_valid(param,missing_param):
    if param.get('a') == None:
        if missing_param == None:
            print(f"ERROR :/{CATEGORY}/{METRIC_NAME} missing the request parameter! You can go to glassnode website to view it the parameter")
            return False
        else:
            param = missing_param
            return check_param_valid(param,None)
    else:
        return True
            
def check_date_in_range(start_date, end_date, timerange):
    
    # Compare the user input timestamps with the timerange automatic change the timerange 
    if start_date >= timerange["min"]:
        if end_date <= timerange["max"]:
            return start_date,end_date
        else:
            return start_date,timerange["max"]
    elif end_date<= timerange['max']:
        return timerange['min'],end_date
    else:
        return timerange['min'],timerange['max']
    
def unix_to_utc_date(unix_timestamp):
    # Convert Unix timestamp to UTC datetime
    utc_datetime = datetime.fromtimestamp(unix_timestamp, tz=timezone.utc)
    
    # Format the UTC datetime in 'YYYY-MM-DD HH:MM:SS' format
    formatted_date = utc_datetime.strftime('%Y-%m-%d %H:%M:%S')
    
    return formatted_date

def unix_to_gmt_date(unix_timestamp):
    # Define GMT+8 timezone
    gmt8 = timezone(timedelta(hours=8))
    
    # Convert Unix timestamp to GMT+8 datetime
    local_datetime = datetime.fromtimestamp(unix_timestamp, tz=gmt8)
    
    # Format the datetime
    formatted_date = local_datetime.strftime('%Y-%m-%d %H:%M:%S')
    
    return formatted_date

def get_db_ids(conn, job):
    
    ids = {'asset_id': None, 'exchange_id': None,
           'resolution_id': None, 'category_id': None,
           'duration_seconds': 0}
    
    coin = job.get('a')
    exch = job.get('e')
    resol = job.get('i')
    if isinstance(coin, str): coin = coin.strip()
    if isinstance(exch, str): exch = exch.strip()
    if isinstance(resol, str): resol = resol.strip()
    category = job.get('category_name')
    if isinstance(category, str): category = category.strip()

    with conn.cursor() as cur:
        if exch:
            cur.execute("SELECT exchange_id FROM exchange WHERE LOWER(exchange_name)=LOWER(%s)", (exch,))
            result = cur.fetchone()
            if result is None:
                ids['exchange_id'] = add_new_ids(conn,"exchange","exchange_name",exch,"exchange_id")
            else:
                ids['exchange_id'] = result[0]

        else:
            cur.execute("SELECT exchange_id FROM exchange WHERE LOWER(exchange_name)=LOWER('Aggregated');")
            ids['exchange_id'] = cur.fetchone()[0]

        cur.execute("SELECT resolution_id,duration_seconds FROM resolution WHERE resolution=%s", (covert_resolution(resol),))
        r = cur.fetchone(); ids['resolution_id'],ids['duration_seconds'] = r

        cur.execute("SELECT asset_id FROM asset WHERE LOWER(symbol)=LOWER(%s)", (coin,))
        row = cur.fetchone(); ids['asset_id'] = row[0] if row else None

        cur.execute("SELECT category_id FROM category WHERE LOWER(category_name)=LOWER(%s)", (CATEGORY,))
        result = cur.fetchone()

        if result is None:
            ids['category_id'] = add_new_ids(conn,"category","category_name",CATEGORY,"category_id")
        else:
            ids['category_id'] = result[0]
    return ids

def covert_resolution(resolution):
    if resolution == '24h':
        return '1d'
    
    return resolution

def add_new_ids(conn,table_name,row_name,value,id):
    

    with conn.cursor() as cur:

        cur.execute(f"SELECT COUNT(*) FROM {table_name};")
        row_count = cur.fetchone()[0] + 1
        cur.execute(f"SELECT setval('public.{table_name}_{id}_seq', %s, false);", (row_count,))

        cur.execute(f"INSERT INTO {table_name} ({row_name}) VALUES (%s) RETURNING {id}", (value,))

        conn.commit()
        return cur.fetchone()[0]


def get_or_create_metric(conn,ids,params): 

    param = {key: params[key] for key in ['a', 'i'] if key in params}
    endpoint_path = f"{base_url}?{urlencode(param)}"


    sql = '''
    INSERT INTO metric(metric, asset_id, exchange_id, category_id, resolution_id, source_id, is_multidim, unit, endpoint_path,range)
    VALUES(%s, %s, %s, %s, %s, %s, %s, %s, %s,0)
    ON CONFLICT(metric, asset_id, exchange_id, source_id, resolution_id,unit,range) DO NOTHING
    RETURNING metric_id;
    '''
    params =(
        f"/{METRIC_NAME}",
        ids['asset_id'],
        ids['exchange_id'],
        ids['category_id'],
        ids['resolution_id'],
        source_id,
        is_mf,
        params['c'],
        endpoint_path
    )
    try:
        with conn.cursor() as cur:
            # calculate the row and reset the metric_id
            cur.execute("SELECT COUNT(*) FROM metric;")
            row_count = cur.fetchone()[0] + 2
            cur.execute("SELECT setval('public.metric_metric_id_seq', %s, false);", (row_count,))
         
            cur.execute(sql, params)
            r = cur.fetchone()
            if r:
                conn.commit()
                return r[0]
    except Exception as e:
        print(f"Error inserting data: {e}")
        conn.rollback()  # Rollback in case of error
        return None