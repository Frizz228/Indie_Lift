import asyncio, json, os
from fastapi import FastAPI
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

MODEL = "claude-sonnet-5-5"
DEMO = not os.getenv("ANTHROPIC_API_KEY")  # no key -> simulated agents

if not DEMO:
    from anthropic import AsyncAnthropic
    client = AsyncAnthropic()

PLATFORMS = {
    "Steam": "Wishlists, demos, festivals, community. Usually a paid game.",
    "Google Play": "ASO, retention, paid acquisition. Usually free-to-play.",
    "App Store": "Strict review, TestFlight, featuring. Needs Apple Developer account.",
}

AGENTS = {
    "analyst": ("Market analyst", "You analyze the indie game market: competitors, niche, tags, audience. Show where the game can stand out."),
    "store": ("Store page", "You write the store page: description, keywords and screenshot captions following the platform's rules."),
    "marketer": ("Marketer", "You plan promotion: social media, trailer, creators and streamers, ads."),
    "adapter": ("Platform adaptation", "You assess what to change for the platform: controls, performance, monetization."),
    "release": ("Release", "You plan the launch: accounts, builds, tests, store requirements, deadlines."),
    "feedback": ("Feedback", "You describe how to collect reviews and metrics after release and what fixes to suggest."),
}

app = FastAPI()


def sse(event: dict) -> str:
    return f"data: {json.dumps(event, ensure_ascii=False)}\n\n"


async def run_agent(key, order, platform, context, q):
    title, system = AGENTS[key]
    await q.put({"agent": key, "type": "status", "status": "working"})
    system += f" Platform profile: {platform}: {PLATFORMS[platform]} Answer in under 120 words, plain text, no markdown."
    prompt = order + (f"\n\nMarket analysis:\n{context}" if context else "")
    text = ""
    if DEMO:
        for word in f"[demo] {title} agent working on: {order}".split():
            text += word + " "
            await q.put({"agent": key, "type": "delta", "text": word + " "})
            await asyncio.sleep(0.12)
        await asyncio.sleep(1)
    else:
        async with client.messages.stream(
            model=MODEL, max_tokens=500, system=system,
            messages=[{"role": "user", "content": prompt}],
        ) as stream:
            async for chunk in stream.text_stream:
                text += chunk
                await q.put({"agent": key, "type": "delta", "text": chunk})
    await q.put({"agent": key, "type": "status", "status": "done"})
    return text


async def orchestrate(game, genre, budget, platform, q):
    order = f"Game: {game}. Genre: {genre}. Budget: {budget}. Platform: {platform}."
    await q.put({"agent": "orchestrator", "type": "status", "status": "working"})
    await q.put({"agent": "orchestrator", "type": "log", "text": f"Order accepted. Platform profile: {platform}."})
    # Stage 1: analyst, others depend on its result
    analysis = await run_agent("analyst", order, platform, "", q)
    await q.put({"agent": "orchestrator", "type": "log", "text": "Analysis ready. Starting four agents in parallel."})
    # Stage 2: four agents in parallel
    await asyncio.gather(*(run_agent(k, order, platform, analysis, q) for k in ("store", "marketer", "adapter", "release")))
    # Stage 3: feedback plan
    await q.put({"agent": "orchestrator", "type": "log", "text": "Launch prepared. Planning post-release feedback."})
    await run_agent("feedback", order, platform, analysis, q)
    await q.put({"agent": "orchestrator", "type": "status", "status": "done"})
    await q.put(None)


@app.get("/stream")
async def stream(game: str, genre: str, budget: str, platform: str = "Steam"):
    if platform not in PLATFORMS:
        platform = "Steam"
    q: asyncio.Queue = asyncio.Queue()
    task = asyncio.create_task(orchestrate(game, genre, budget, platform, q))

    async def events():
        try:
            while (event := await q.get()) is not None:
                yield sse(event)
            yield sse({"type": "end"})
        finally:
            task.cancel()

    return StreamingResponse(events(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/meta")
def meta():
    return {"demo": DEMO, "agents": {k: v[0] for k, v in AGENTS.items()}, "platforms": list(PLATFORMS)}


@app.get("/")
def index():
    return FileResponse("static/index.html")


app.mount("/static", StaticFiles(directory="static"), name="static")
