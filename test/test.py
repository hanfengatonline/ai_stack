import requests, time

url = "https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get"
headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/81.0.4044.138 Safari/537.36"}
params = {
    "lmt": "0", "klt": "101", "secid": "1.601899",
    "fields1": "f1,f2,f3,f7",
    "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,f63,f64,f65",
    "ut": "b2884a393a59ad64002292a3e90d46a5",
    "_": int(time.time() * 1000)
}
r = requests.get(url, params=params, headers=headers, timeout=15)
print(r.status_code, r.headers.get("content-type"))
print(r.text[:200])