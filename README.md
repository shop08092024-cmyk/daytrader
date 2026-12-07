# Day Trader Terminal

An animated research dashboard for the US (NYSE) and Indian (NSE) markets, built on the
[day-trader-skill](https://github.com/Jakeschincariol/day-trader-skill) Claude plugin (MIT).

- **Market Flow**: every stock's intraday path as glowing threads, a beeswarm of the whole market, sector breadth, scanner hits and headlines.
- **Pipeline**: scanner → news → entry (15-min opening-range breakout) → exit (stop + 2R) → Time Machine → budget → risk, run on real data.
- **Time Machine**: 10,000 replays built from the stock's last 60 days of real 5-minute bars.
- **F&O** (local only, Angel One SmartAPI): option chain with OI, IV and Greeks, PCR, max pain and near-month futures for all 242 NSE F&O underlyings.
- **Orders**: paper only. Nothing in this project places a real order.

## Run locally (full version, including live F&O)

Needs Python 3.8+. No packages to install.

1. Copy `angel_config.example.json` to `angel_config.json` and fill in your SmartAPI key, client ID, PIN and TOTP secret. **This file is git-ignored. Never commit it.**
2. Run `START.bat` (Windows) or `python server.py`, then open http://127.0.0.1:8765

## Hosted version

The Vercel deployment runs the same app with Yahoo Finance data (free, may be delayed).
Angel One live F&O is turned off there on purpose: it needs your personal login and registered static IP.

## Data and disclaimers

Yahoo Finance endpoints are free and unofficial and can lag. The Time Machine is a simulation, not a prediction.
This is a research tool, not investment advice.

The files in `vendor/day-trader-skill/` are copied unchanged from the day-trader-skill plugin
(MIT License, Copyright (c) 2026 Jake Schincariol; see `vendor/day-trader-skill/LICENSE`).
