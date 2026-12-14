# frontend

Investigation dashboard: alerts, the evidence behind each one, linked accounts and analyst verdicts. Plain HTML, CSS and JavaScript with no build step; the scoring API serves this folder at http://127.0.0.1:8000/dashboard. Design: [ADR 0008](../docs/architecture-decisions/0008-investigation-dashboard.md).

| File | Purpose |
| --- | --- |
| `index.html` | Page layout |
| `app.js` | Polls the API every 3 seconds, draws the charts and the alert detail |
| `style.css` | Light theme; colours defined once as roles |

## What it shows

- **Last 60 minutes:** payments scored, alerts, open alerts, confirmed fraud, false alarms, median scoring time; payments and alerts per minute as two separate charts (never one chart with two scales).
- **Alert queue:** open, reviewed or all, newest first, with the main reason for each.
- **Alert detail** (link: `#/alert/<transaction_id>`):
  - the payment
  - the score against the alert threshold
  - why it was flagged, as bars showing how much each signal raised the score
  - linked cards and devices
  - the card's and the device's other payments
  - every model input
  - verdict buttons

Every chart also has a table view. Status colours always come with a symbol and a word.

## Run it

```bash
uvicorn api.app:app --port 8000
python -m ingestion.generator --sink gateway --realtime --eps 20 --count 0   # live data
```

Then open http://127.0.0.1:8000/. Full walkthrough: [docs/demo.md](../docs/demo.md).
