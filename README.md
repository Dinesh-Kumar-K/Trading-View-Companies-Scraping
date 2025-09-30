```markdown
# TradingView Stock Screener Data Extraction

This notebook demonstrates how to extract stock data from TradingView using their API.

## 1. Importing Libraries and Setup

First, we import all the necessary libraries and set up some utility functions.

```python
#import
import requests
from bs4 import BeautifulSoup
import pandas as pd
import re
from concurrent.futures import ThreadPoolExecutor
from tqdm import tqdm
import json
import aiohttp
import asyncio
import nest_asyncio
nest_asyncio.apply()
tqdm.pandas()
import datetime
import pytz
date_time = lambda: datetime.datetime.now(pytz.timezone('Asia/Kolkata')).strftime('%d-%m-%Y_%H-%M-%S')
```

We can test the `date_time` function to see its output.

```python
date_time()
```

## 2. Defining Request Parameters

Here, we define the `headers` and `params` for the HTTP POST request to the TradingView API. The `data` variable contains a JSON payload specifying the type of data we want to retrieve (stock screener results) and various filtering and sorting criteria.

```python
headers = {
    'accept': 'application/json',
    'accept-language': 'en-US,en;q=0.9',
    'content-type': 'text/plain;charset=UTF-8',
    'origin': 'https://www.tradingview.com',
    'priority': 'u=1, i',
    'referer': 'https://www.tradingview.com/',
    'sec-ch-ua': '"Google Chrome";v="137", "Chromium";v="137", "Not/A)Brand";v="24"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'empty',
    'sec-fetch-mode': 'cors',
    'sec-fetch-site': 'same-site',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36',
    # 'cookie': 'cookiePrivacyPreferenceBannerProduction=notApplicable; _ga=GA1.1.2042361843.1749536645; cookiesSettings={"analytics":true,"advertising":true}; _gcl_au=1.1.1217417905.1749541382; device_t=VEo5eEJnOjA.tcVFEl2LGMBjWTOuIX8FkDyn76njDfI2RiwDvjlq_SM; sessionid=kv049fy4i0x3hg849isarq8zuj8tk2bs; sessionid_sign=v3:os/g3P0CnfjJ2uFSBgl2FkoVL45aNyGbgzPNiqnX4MY=; _ga_YVVRYGL0E0=GS2.1.s1749541381$o2$g1$t1749541431$j10$l0$h0; png=18f29fd9-0d1c-4fec-8add-5e321dfb95ef; etg=18f29fd9-0d1c-4fec-8add-5e321dfb95ef; cachec=18f29fd9-0d1c-4fec-8add-5e321dfb95ef; tv_ecuid=18f29fd9-0d1c-4fec-8add-5e321dfb95ef; _sp_ses.cf1a=*; _sp_id.cf1a=9f6222a5-0f09-4a42-9449-0679fa2a59fd.1749536644.3.1749545576.1749541416.07b5db25-4885-420b-b597-f63b0fb4c6b8.08c48473-02fd-4810-982c-937eeecb4787.b5804c08-05f1-4f58-89ac-a2649386e5ed.1749545561609.3',
}

params = {
    'label-product': 'screener-stock',
}

data = '{"columns":["name","description","logoid","update_mode","type","typespecs","close","pricescale","minmov","fractional","minmove2","currency","change","volume","relative_volume_10d_calc","market_cap_basic","fundamental_currency_code","price_earnings_ttm","earnings_per_share_diluted_ttm","earnings_per_share_diluted_yoy_growth_ttm","dividends_yield_current","sector.tr","market","sector","recommendation_mark","exchange"],"filter":[{"left":"is_primary","operation":"equal","right":true}],"ignore_unknown_fields":false,"options":{"lang":"en"},"price_conversion":{"to_currency":"usd"},"range":[0,60000],"sort":{"sortBy":"market_cap_basic","sortOrder":"desc"},"symbols":{},"markets":["america","argentina","australia","austria","bahrain","bangladesh","belgium","brazil","canada","chile","china","colombia","cyprus","czech","denmark","egypt","estonia","finland","france","germany","greece","hongkong","hungary","iceland","india","indonesia","ireland","israel","italy","japan","kenya","kuwait","latvia","lithuania","luxembourg","malaysia","mexico","morocco","netherlands","newzealand","nigeria","norway","pakistan","peru","philippines","poland","portugal","qatar","romania","russia","ksa","serbia","singapore","slovakia","rsa","korea","spain","srilanka","sweden","switzerland","taiwan","thailand","tunisia","turkey","uae","uk","venezuela","vietnam"],"filter2":{"operator":"and","operands":[{"operation":{"operator":"or","operands":[{"operation":{"operator":"and","operands":[{"expression":{"left":"type","operation":"equal","right":"stock"}},{"expression":{"left":"typespecs","operation":"has","right":["common"]}}]}},{"operation":{"operator":"and","operands":[{"expression":{"left":"type","operation":"equal","right":"stock"}},{"expression":{"left":"typespecs","operation":"has","right":["preferred"]}}]}},{"operation":{"operator":"and","operands":[{"expression":{"left":"type","operation":"equal","right":"dr"}}]}},{"operation":{"operator":"and","operands":[{"expression":{"left":"type","operation":"equal","right":"fund"}},{"expression":{"left":"typespecs","operation":"has_none_of","right":["etf"]}}]}}]}}]}}'
```

## 3. Making the API Request

We use the `requests.post` method to send our request to the TradingView scanner endpoint.

```python
response = requests.post('https://scanner.tradingview.com/global/scan', params=params, headers=headers, data=data)
```

## 4. Processing the Response

The API returns data in JSON format. We first redefine `null`, `false`, and `true` to be compatible with Python's `eval()` function. Then, we inspect the raw response text.

```python
null = None
false = False
true = True
```

```python
response.text
```

The JSON response is then parsed using `eval()` and normalized into a pandas DataFrame for easier manipulation.

```python
primary_companies_list = pd.json_normalize(eval(response.text)['data'])
```

We then create a new DataFrame `primary_companies_df` from the 'd' column of the normalized list, which contains the actual company data.

```python
primary_companies_df = pd.DataFrame([i for i in primary_companies_list['d'].values])
```

We assign meaningful column names to the DataFrame.

```python
primary_companies_df.columns = ["name","description","logoid","update_mode","type","typespecs","close","pricescale","minmov","fractional","minmove2","currency","change","volume","relative_volume_10d_calc","market_cap_basic","fundamental_currency_code","price_earnings_ttm","earnings_per_share_diluted_ttm","earnings_per_share_diluted_yoy_growth_ttm","dividends_yield_current","sector.tr","market","sector","recommendation_mark","exchange"]
```

Finally, we display the last 10 records in a dictionary format.

```python
primary_companies_df.tail(10).to_dict('records')
```

## 5. Saving the Data (Optional)

The commented-out line below shows how you can save the extracted data to a CSV file, including a timestamp in the filename.

```python
# primary_companies_df.to_csv(f'/content/drive/MyDrive/Company Work/Company Projects/Trading Views/datas/primary_companies_list_from_tradingview_output_{date_time()}.csv', index=False)
```

This notebook provides a basic framework for fetching stock data from TradingView. You can expand upon this by:
*   Adding more sophisticated error handling.
*   Implementing pagination if more data is available.
*   Extracting additional fields from the API response.
*   Performing further analysis on the collected data.
```

---

```markdown
# Tradingview Data Harvesting

This document outlines the process of extracting company data from TradingView using Python.

## Libraries

The following Python libraries are imported to facilitate the data extraction and manipulation:

```python
#import
import requests
from bs4 import BeautifulSoup
import pandas as pd
import re
from concurrent.futures import ThreadPoolExecutor
from tqdm import tqdm
import json
import aiohttp
import asyncio
import nest_asyncio
nest_asyncio.apply()
tqdm.pandas()
import datetime
import pytz
date_time = lambda: datetime.datetime.now(pytz.timezone('Asia/Kolkata')).strftime('%H:%M:%S-%d-%m-%y')
```

## Input File

The process begins by loading a CSV file containing primary company information.

```python
input_df = pd.read_csv('/content/drive/MyDrive/Company Work/Company Projects/Trading Views/datas/primary_companies_list_from_tradingview_output_10-06-2025_15-33-20.csv')
```

A new 'id' column is added to the DataFrame for unique identification of each company.

```python
input_df['id'] = list(range(len(input_df)))
```

Rows with missing 'name' values are filtered out.

```python
input_vdf = input_df[input_df['name'].notna()]
```

A 'ticker_symbol_url' column is created by concatenating the 'exchange' and 'name' columns, which will be used to construct the TradingView URL for each company.

```python
input_vdf['ticker_symbol_url'] = input_vdf.progress_apply(lambda x: str(x['exchange'])+'-'+ str(x['name']),axis=1)
```

The generated 'ticker_symbol_url' column is displayed.

```python
input_vdf['ticker_symbol_url']
```

## Functions

Several functions are defined to handle the data extraction logic.

### `extract_data(response, id)`

This function parses the HTML response from a TradingView page to extract specific company data. It looks for a `<script>` tag containing `application/prs.init-data+json` and extracts the relevant symbol information.

```python
def extract_data(response,id):
  res_json = {}
  global bar
  soup = BeautifulSoup(response,'lxml')
  try:
    data = json.loads(soup.find_all('script', type='application/prs.init-data+json')[3].text.strip())
    res_json = data[next(iter(data))]['data']['symbol']
    res_json['status'] = "Yes"
  except:
    res_json['status'] = "No"
  res_json['id'] = id
  bar.update(1)
  return res_json
```

### `trading_fetch(tic, id)`

This function fetches the HTML content of a TradingView company symbol page. It constructs the URL using the provided ticker symbol and sends an HTTP GET request with a defined user-agent. It then calls `extract_data` to process the response.

```python
def trading_fetch(tic,id):
    url = f"https://in.tradingview.com/symbols/{tic}/"
    headers = {"User-Agent":'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36'}
    try:
      response  = requests.get(url,headers = headers)
      return extract_data(response.text,id)
    except:
      return {'status':'No','id':id}
```

A single call to `trading_fetch` is made for demonstration purposes, with progress tracking.

```python
bar = tqdm(total=1,desc="Harvesting :")
data = trading_fetch('OTC-SNEJF',0)
bar.close()
```

The extracted data from this single call is not displayed here as it's part of a larger process.

```python
# data
```

## Compile

This section prepares for the bulk extraction of data from a subset of the input DataFrame.

A specific range of the `input_vdf` DataFrame is selected for processing.

```python
test_input_df = input_vdf[40000:45000]
tocker_url = test_input_df['ticker_symbol_url']
ids = test_input_df['id']
```

The `trading_fetch` function is executed concurrently for all the selected companies using `ThreadPoolExecutor`. This significantly speeds up the data retrieval process. A progress bar (`tqdm`) is used to monitor the harvesting progress.

```python
with ThreadPoolExecutor(max_workers=4) as executor:
    bar = tqdm(total=len(tocker_url),desc="Harvesting :")
    futures = [i for i in executor.map(trading_fetch,tocker_url,ids)]
    bar.close()
```

The results from the concurrent fetches are processed and combined into a single DataFrame.

```python
results_data = [pd.json_normalize(i) for i in futures]
test_out = pd.concat(results_data,axis=0)
```

A helper function `descriptions_fun` is defined to extract the first element from a list, which is used to get the company description.

```python
def descriptions_fun(dic):
  try:
    return dic[0]
  except:
    return None
```

The extracted data from `test_out` is merged with the original `test_input_df` based on the 'id' column. The 'ast_business_description.children' column is then processed using `descriptions_fun` to populate the 'descriptions' column.

```python
final_df = pd.merge(test_input_df,test_out,on='id',how='left')
final_df['descriptions'] = final_df['ast_business_description.children'].progress_apply(descriptions_fun)
```

The data types of the columns in `final_df` are not explicitly displayed here.

```python
# dict(final_df.dtypes)
```

A list for proper column names is initialized, but the loop to populate it is incomplete.

```python
proper_columns = []
for i in list(final_df.columns):
    proper_columns
```

## Output

The columns of the final DataFrame are listed.

```python
list(final_df.columns)
```

A count of the 'status' column is shown, indicating how many companies were successfully processed ("Yes") and how many failed ("No").

```python
final_df['status'].value_counts()
```

A helper function `df_range_index` is defined to create a string representation of the index range of a DataFrame.

```python
def df_range_index(df):
      return f"{df.index[0].__str__()}-{df.index[-1].__str__()}"
```

The index range of the `test_input_df` is captured.

```python
rangess = df_range_index(test_input_df)
```

The captured index range is displayed.

```python
rangess
```

## Export

The processed data is exported to a CSV file. The filename includes the index range of the processed data, a descriptive title, and a timestamp for uniqueness.

```python
final_df.to_csv(f'/content/drive/MyDrive/Company Work/Company Projects/Trading Views/datas/50k_{df_range_index(test_input_df)} Primary Companies Harvesting Trading Details from a TradingView Source Output File {date_time()}.csv')
```

An empty cell follows, indicating the end of the notebook content.

```python

```
```