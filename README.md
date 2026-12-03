# IndieLift: AI agency with live dashboard

## Run locally
    pip install -r requirements.txt
    export ANTHROPIC_API_KEY=sk-ant-...   # Windows: set ANTHROPIC_API_KEY=...
    uvicorn main:app --reload
Open http://localhost:8000. Without a key the agents run in demo mode (simulated).

## Deploy (Render / Railway)
Build: `pip install -r requirements.txt`
Start: `uvicorn main:app --host 0.0.0.0 --port $PORT`
Env var: ANTHROPIC_API_KEY

## How it works
Orchestrator -> analyst -> store, marketer, adapter, release (parallel) -> feedback.
Every agent pushes events into a queue; /stream sends them to the browser via SSE.
