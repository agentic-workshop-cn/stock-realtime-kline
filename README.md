# Stock Realtime Kline

一个基于 `tdxpy` 的 A 股实时行情和 K 线查看小工具。

## 功能

- 命令行指定股票代码，例如 `python realtime_kline.py 600367`
- 本地网页查看实时行情
- 支持日内、日 K、周 K、月 K 切换
- 鼠标悬浮 K 线显示开高低收、成交量、成交额
- 展示五档盘口

## 安装依赖

```powershell
pip install -r requirements.txt
```

## 启动网页

```powershell
python realtime_kline.py 600367 --tdx-server 123.125.108.14:7709
```

然后打开：

```text
http://127.0.0.1:8765/
```

## 抓取一次 JSON

```powershell
python realtime_kline.py 600367 --once --period day --tdx-server 123.125.108.14:7709
```

`--period` 支持：

- `intraday`：日内 1 分钟 K 线
- `day`：日 K
- `week`：周 K
- `month`：月 K

## 测试

```powershell
python -m unittest tests.test_realtime_600367_kline
```
