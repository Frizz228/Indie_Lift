# IndieLift: AI agency with live dashboard (single file)
# Install:  pip install fastapi uvicorn anthropic
# Run:      python agency.py     (opens http://localhost:8000)
import asyncio, json, os, threading, webbrowser
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, StreamingResponse

MODEL = "claude-sonnet-5-5"

PLATFORMS = {
    "Steam": "Wishlists, demos, festivals, community. Usually a paid game.",
    "Google Play": "ASO, retention, paid acquisition. Usually free-to-play.",
    "App Store": "Strict review, TestFlight, featuring. Needs an Apple Developer account.",
}
AGENTS = {
    "analyst": ("Market analyst", "You analyze the indie game market: competitors, niche, tags, audience. Show where the game can stand out."),
    "store": ("Store page", "You write the store page: description, keywords and screenshot captions following the platform's rules."),
    "marketer": ("Marketer", "You plan promotion: social media, trailer, creators and streamers, ads."),
    "adapter": ("Platform adaptation", "You assess what to change for the platform: controls, performance, monetization."),
    "release": ("Release", "You plan the launch: accounts, builds, tests, store requirements, deadlines."),
    "feedback": ("Feedback", "You describe how to collect reviews and metrics after release and which fixes to suggest."),
}

app = FastAPI()


def sse(ev: dict) -> str:
    return f"data: {json.dumps(ev, ensure_ascii=False)}\n\n"


async def run_agent(key, order, platform, context, q, client):
    title, system = AGENTS[key]
    await q.put({"agent": key, "type": "status", "status": "working"})
    system += f" Platform profile: {platform}: {PLATFORMS[platform]} Answer in under 120 words, plain text, no markdown."
    prompt = order + (f"\n\nMarket analysis:\n{context}" if context else "")
    text = ""
    try:
        if client is None:  # demo mode
            for w in f"[demo] {title} agent is working on: {order}".split():
                text += w + " "
                await q.put({"agent": key, "type": "delta", "text": w + " "})
                await asyncio.sleep(0.1)
            await asyncio.sleep(0.8)
        else:
            async with client.messages.stream(
                model=MODEL, max_tokens=500, system=system,
                messages=[{"role": "user", "content": prompt}],
            ) as s:
                async for chunk in s.text_stream:
                    text += chunk
                    await q.put({"agent": key, "type": "delta", "text": chunk})
        await q.put({"agent": key, "type": "status", "status": "done"})
    except Exception as e:
        await q.put({"agent": key, "type": "status", "status": "error", "text": str(e)[:300]})
    return text


async def orchestrate(d, q):
    platform = d.get("platform") if d.get("platform") in PLATFORMS else "Steam"
    order = f"Game: {d.get('game')}. Genre: {d.get('genre')}. Budget: {d.get('budget')}. Platform: {platform}."
    key = (d.get("api_key") or os.getenv("ANTHROPIC_API_KEY") or "").strip()
    client = None
    if key:
        from anthropic import AsyncAnthropic
        client = AsyncAnthropic(api_key=key)
    log = lambda t: q.put({"agent": "orchestrator", "type": "log", "text": t})
    await q.put({"agent": "orchestrator", "type": "status", "status": "working"})
    await log(f"Order accepted. Platform profile: {platform}." + ("" if client else " No API key: demo mode."))
    analysis = await run_agent("analyst", order, platform, "", q, client)
    await log("Analysis ready. Starting four agents in parallel.")
    await asyncio.gather(*(run_agent(k, order, platform, analysis, q, client)
                           for k in ("store", "marketer", "adapter", "release")))
    await log("Launch prepared. Planning post-release feedback.")
    await run_agent("feedback", order, platform, analysis, q, client)
    await q.put({"agent": "orchestrator", "type": "status", "status": "done"})
    await q.put(None)


@app.post("/run")
async def run(request: Request):
    d = await request.json()
    q: asyncio.Queue = asyncio.Queue()
    task = asyncio.create_task(orchestrate(d, q))

    async def events():
        try:
            while (ev := await q.get()) is not None:
                yield sse(ev)
            yield sse({"type": "end"})
        finally:
            task.cancel()

    return StreamingResponse(events(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/", response_class=HTMLResponse)
def index():
    return PAGE.replace("__AGENTS__", json.dumps({k: v[0] for k, v in AGENTS.items()})) \
               .replace("__PLATFORMS__", json.dumps(list(PLATFORMS)))


PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>IndieLift live dashboard</title>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Onest:wght@400;600&display=swap">
<style>
:root{--bg:#0F0F0F;--panel:#1A1A1A;--acc:#DAFA9C;--mute:#8F8F8F;--err:#ff8a80}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:#fff;font-family:'Onest',system-ui,sans-serif}
main{max-width:1200px;margin:0 auto;padding:32px 24px 96px;display:flex;flex-direction:column;gap:28px}
h1{margin:0;font-size:clamp(32px,5vw,60px);line-height:1.02;letter-spacing:-.035em;font-weight:600}
p{margin:0;color:var(--mute);line-height:1.5}
form{display:flex;flex-wrap:wrap;gap:12px;align-items:end}
label{display:flex;flex-direction:column;gap:6px;font-size:14px;color:var(--mute);flex:1 1 200px}
input{background:var(--panel);border:1px solid #2a2a2a;border-radius:12px;padding:14px;color:#fff;font:inherit;font-size:16px}
input:focus-visible,button:focus-visible{outline:2px solid var(--acc);outline-offset:2px}
.tabs{display:flex;gap:8px;flex-wrap:wrap;width:100%}
button{font:inherit;font-weight:600;border:0;border-radius:12px;padding:13px 24px;min-height:48px;cursor:pointer;background:var(--panel);color:#fff}
button[aria-pressed=true],.go{background:var(--acc);color:var(--bg)}
button:disabled{opacity:.5;cursor:default}
#orch{background:var(--panel);border-radius:20px;padding:24px 28px;display:flex;flex-direction:column;gap:14px}
.bar{height:6px;background:#2a2a2a;border-radius:3px;overflow:hidden}
#fill{height:100%;width:0;background:var(--acc);transition:width .3s}
#log{font-size:15px;color:var(--mute);display:flex;flex-direction:column;gap:4px;min-height:22px}
#grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:16px}
.card{background:var(--panel);border-radius:20px;padding:24px;display:flex;flex-direction:column;gap:12px;min-height:200px;border:1px solid transparent}
.card.working{border-color:var(--acc)}.card.error{border-color:var(--err)}
.head{display:flex;justify-content:space-between;align-items:center;gap:12px}
.head b{font-size:20px;letter-spacing:-.02em}
.st{font-size:14px;color:var(--mute)}.working .st{color:var(--acc)}.done .st{color:#fff}.error .st{color:var(--err)}
.out{font-size:15px;line-height:1.55;white-space:pre-wrap;color:#d8d8d8;margin:0;font-family:inherit}
.working .out::after{content:"";display:inline-block;width:8px;height:1em;background:var(--acc);margin-left:2px;vertical-align:text-bottom;animation:b 1s steps(2) infinite}
@keyframes b{50%{opacity:0}}
@media (prefers-reduced-motion:reduce){.working .out::after{animation:none}}
</style></head>
<body><main>
<header style="display:flex;flex-direction:column;gap:16px">
  <h1>IndieLift live dashboard</h1>
  <p>Describe the game and watch the agents work. Leave the API key empty to try demo mode.</p>
</header>
<form id="f">
  <label>Game<input name="game" value="Pixel Hero" required></label>
  <label>Genre<input name="genre" value="Pixel platformer" required></label>
  <label>Budget<input name="budget" value="$5,000" required></label>
  <label>Anthropic API key (optional)<input name="api_key" type="password" placeholder="sk-ant-..." autocomplete="off"></label>
  <div class="tabs" id="tabs"></div>
  <button class="go" id="run" type="submit">Start the agents</button>
  <button id="copy" type="button" disabled>Copy all results</button>
</form>
<section id="orch" aria-live="polite">
  <div class="head"><b>Orchestrator</b><span class="st" id="ost">Waiting for an order</span></div>
  <div class="bar"><div id="fill"></div></div>
  <div id="log"></div>
</section>
<section id="grid"></section>
</main>
<script>
const AGENTS = __AGENTS__, PLATFORMS = __PLATFORMS__;
const $ = (s) => document.querySelector(s);
const LABEL = {waiting:"Waiting", working:"Working", done:"Done", error:"Error"};
let platform = PLATFORMS[0];

function tabs(){
  $("#tabs").innerHTML = "";
  PLATFORMS.forEach((p) => {
    const b = document.createElement("button");
    b.type = "button"; b.textContent = p; b.setAttribute("aria-pressed", p === platform);
    b.onclick = () => { platform = p; tabs(); };
    $("#tabs").append(b);
  });
}
function setStatus(c, s){ c.className = "card " + s; c.querySelector(".st").textContent = LABEL[s]; }
function grid(){
  $("#grid").innerHTML = "";
  for (const [k, t] of Object.entries(AGENTS)){
    const c = document.createElement("article"); c.id = k;
    c.innerHTML = `<div class="head"><b>${t}</b><span class="st"></span></div><pre class="out"></pre>`;
    setStatus(c, "waiting"); $("#grid").append(c);
  }
}
tabs(); grid();

$("#copy").onclick = () => {
  const txt = Object.entries(AGENTS).map(([k, t]) => t + "\n" + document.querySelector("#" + k + " .out").textContent).join("\n\n");
  navigator.clipboard.writeText(txt); $("#copy").textContent = "Copied";
  setTimeout(() => $("#copy").textContent = "Copy all results", 1500);
};

$("#f").addEventListener("submit", async (e) => {
  e.preventDefault();
  grid(); $("#log").textContent = ""; $("#fill").style.width = "0"; $("#ost").textContent = "Working";
  $("#run").disabled = true; $("#copy").disabled = true;
  const d = Object.fromEntries(new FormData(e.target)); d.platform = platform;
  let done = 0;
  const handle = (ev) => {
    if (ev.type === "log"){ const l = document.createElement("div"); l.textContent = ev.text; $("#log").append(l); }
    else if (ev.agent === "orchestrator") $("#ost").textContent = LABEL[ev.status];
    else if (ev.agent){
      const c = document.getElementById(ev.agent);
      if (ev.type === "delta") c.querySelector(".out").textContent += ev.text;
      if (ev.type === "status"){
        setStatus(c, ev.status);
        if (ev.status === "error") c.querySelector(".out").textContent = "Failed: " + ev.text;
        if (ev.status === "done" || ev.status === "error") $("#fill").style.width = (++done / 6 * 100) + "%";
      }
    }
  };
  try {
    const r = await fetch("/run", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(d)});
    const rd = r.body.getReader(), dec = new TextDecoder(); let buf = "";
    while (true){
      const {value, done: fin} = await rd.read(); if (fin) break;
      buf += dec.decode(value, {stream:true});
      const parts = buf.split("\n\n"); buf = parts.pop();
      parts.forEach((p) => p.startsWith("data: ") && handle(JSON.parse(p.slice(6))));
    }
  } catch (err) { $("#ost").textContent = "Connection lost"; }
  $("#run").disabled = false; $("#copy").disabled = false;
});
</script></body></html>"""

if __name__ == "__main__":
    import uvicorn
    threading.Timer(1.5, lambda: webbrowser.open("http://localhost:8000")).start()
    uvicorn.run(app, host="127.0.0.1", port=8000)
