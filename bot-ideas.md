# Bot Improvement Ideas
Saved 2026-08-03 for later revisit.

## 1. Consensus Ensemble
Run GB model + heuristic (or a second model) in parallel. Only enter when both agree on direction within a configurable threshold. Cuts false positives.

## 2. Kelly Criterion Sizing
Replace fixed contract caps with confidence-weighted Kelly sizing (0.5x–0.75x). Base calculation: edge / variance, multiplied by a conservative fraction.

## 3. Category Diversification Scoring
Score every trade by market category (crypto, weather, economic, sports). Cap any single category at 50% of portfolio. Our bots are KX*15M crypto only — concentration risk.

## 4. Drawdown Circuit Breaker
Auto-halt all bots when daily portfolio loss exceeds threshold (e.g. 15%). Resume next period. Also add total portfolio drawdown halt (50%) and optional daily API cost cap.

## 5. Weather & Event-Driven Markets
Weather bots showed 74% win rate on temperature markets. These have fundamental drivers (NOAA forecasts) that are easier to model than noisy events. Our feature engineering approach should port directly.

## 6. Trailing Exits with Confidence Decay
Instead of fixed time-based early exit, monitor model conviction over the cycle. Exit when confidence drops below entry threshold or decays faster than a configurable rate.

## 7. Risk-Gated Execution Pipeline
Multi-gate pipeline before any trade: probability estimate → edge check → Kelly sizing → category check → drawdown check. One gate rejects, no trade.

## 8. Spread Capture Overlay
Separate small strategy placing limit orders at bid/ask on high-volume series without directional conviction. Captures spread as low-risk alpha (~10% allocation target).