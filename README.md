# Siltline: live order flow charts

Live charts from free public exchange feeds. No account, no API key, no simulated data.

| Part | Exchange | Markets |
|---|---|---|
| Footprint, order book, big trades | Binance spot | BTC, ETH, SOL, BNB, XRP, DOGE |
| Futures, liquidations, funding | Deribit | BTC, ETH |
| Single orders | Bitfinex | BTC, ETH, SOL, XRP |
| Options gamma | Deribit | BTC, ETH |

**Not real time:** Deribit publishes open interest 8 hours late. This affects the gamma chart and the open interest figure for futures. The page says so in both places.

## Run it

1. Install Python 3.9 or newer from https://www.python.org/downloads/ (on Windows, tick "Add Python to PATH").
2. Unzip this folder.
3. **Windows:** double-click `start-windows.bat`.
   **Mac or Linux:** open a terminal in this folder and run `sh start-mac-linux.sh`.

Or start it by hand:

       pip install -r requirements.txt
       python siltline.py

The page opens at http://localhost:8000. Press Ctrl+C in the terminal to stop.

## What you see

- **Moving background:** each streak is a real trade. In very busy moments only the newest 450 are drawn. Blue is a buy, pink is a sale. It stops when the feed stops.
- **Market tiles:** live price and 24-hour change. Click one to switch.
- **Cumulative delta:** bought minus sold, added up over the loaded minutes.
- **Footprint:** volume sold and bought at each price. The last 60 minutes of real trades load when you start.
- **Order book history:** starts filling when you open the app. Binance does not give out past order books for free, so this chart is empty at first.
- **Order ladder and big trades:** what is waiting now, and what just traded.
- **VWAP, value area, delta divergence:** calculated from the loaded trades. "Set start point" makes them start from a candle you choose.
- **Cells:** show sold and bought, total volume, or delta.
- **All trades:** every trade as it happens.
- **Ladder change:** how much waiting size changed at each price in 10 seconds.
- **Refilled orders and bursts:** possible icebergs and stop runs. They are estimates. The app needs 10 minutes of live data first, and again after each lost connection.
- **Single orders:** each block is one order. "Unknown" means the data cannot prove whether it was filled or cancelled.
- **Gamma:** calculated from option prices and open interest. It assumes how dealers are positioned, which nobody publishes.
- **Check:** each finished minute is compared with the exchange's own candle (open, high, low, close and volume, plus buy volume on Binance). The page shows how many match. A minute that does not match is rebuilt, and marked if it still differs.

If the connection drops, the page says so and stops moving. When it returns, missed trades are fetched by their exact numbers. Order book history has a real gap for that time.

## Change it

- **Pairs:** edit `SYMBOLS` at the top of `siltline.py`. Any Binance spot pair ending in USDT or USDC works.
- **Name, colors and text:** edit `page.html`.

## Put it online for free (Render)

`render.yaml` is already set up for Render's free plan in Singapore.

1. Make a new, empty repository on github.com and upload every file in this folder to it (the files, not the folder itself).
2. Sign in at render.com with GitHub.
3. Choose New, then Blueprint, pick the repository and confirm.

On the free plan the site goes to sleep after 15 minutes without visitors, and takes about a minute to wake up. Order book history and icebergs start again each time. Each open page uses roughly 75 MB of data an hour on a busy market, and the free plan includes 5 GB a month, so about 70 hours of viewing in total. Do not add a payment card if you never want to be charged: without one, Render stops the site until next month instead of billing you. Vercel is made for short requests, so it does not fit this app.

Charts and data here are not financial advice. Trading can lose you money.
