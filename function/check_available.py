from rate_limit import fetch_with_retries
import json

def avaible_metrix(metric,url):
    parts = metric.strip('/').split('/')
    category = parts[0]
    metric_name = parts[1]
    available = False
    param = []

    param_file  = 'all_param.json'

    try:
        with open(param_file,'r') as file:
            all_param = json.load(file)
    except FileNotFoundError:
        all_param = []

    if all_param != [] :
             for param in all_param:
                if category == param["category_name"] and metric_name == param["metric_name"]:
                    return param,True         

    try:
        resp = fetch_with_retries(url+metric,params=[],timeout=30)
        param = resp.json()
        available = True
       
        if param.get('timerange'):
            timerange = param['timerange']
            new = {
                "metric_name" : metric_name,
                "category_name" : category,
                "parameters" : param['parameters'],
                "timerange" : timerange
            }
        else:
            new = {
                "metric_name" : metric_name,
                "category_name" : category,
                "parameters" : param['parameters'],
            }

        if param['parameters'].get('a') == None :
            new = {
                "metric_name" : metric_name,
                "category_name" : category,
                "parameters" : "check",
            }

        all_param.append(new)
        with open(param_file, 'w') as json_file:
            json.dump(all_param, json_file, indent=4)
        
    except Exception as e:
        param = [e]
        available = False
    
    return param,available

def test(metrix):
    import json

    metric_file = 'all_param.json'
    with open(metric_file,'r') as file:
        all_metric = json.load(file)
    
    for m in all_metric:
        name = f"/{m['category_name']}/{m['metric_name']}"

        if name == metrix:
            return m,True
    
    return [],False