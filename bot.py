import os
import random
import base64
import aiohttp
import discord
import gzip
import csv
import pathlib
import traceback

from discord.ext import commands
from dotenv import load_dotenv
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from zoneinfo import ZoneInfo

# =====================
# ENV + CONFIG
# =====================
load_dotenv()

DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
RECO_CHANNEL_ID = int(os.getenv("RECO_CHANNEL_ID", "0"))

SPOTIFY_CLIENT_ID = os.getenv("SPOTIFY_CLIENT_ID")
SPOTIFY_CLIENT_SECRET = os.getenv("SPOTIFY_CLIENT_SECRET")
SPOTIFY_MODE = (os.getenv("SPOTIFY_MODE") or "TOP50").upper().strip()

POST_HOUR = int(os.getenv("POST_HOUR", "19"))
POST_MINUTE = int(os.getenv("POST_MINUTE", "0"))

SPOTIFY_TOP50 = "37i9dQZEVXbMDoHDwVN2tF"
SPOTIFY_VIRAL50 = "37i9dQZEVXbLiRSasKsNU9"

# =====================
# DISCORD SETUP
# =====================
intents = discord.Intents.default()
bot = commands.Bot(command_prefix="!", intents=intents)
scheduler = AsyncIOScheduler(timezone=ZoneInfo("Europe/Budapest"))

# =====================
# VOTE BUTTONS
# =====================
class VoteView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=3600)
        self.watch = set()
        self.skip = set()

    def status(self):
        return f"✅ Nézzük: **{len(self.watch)}**   ⏭️ Passz: **{len(self.skip)}**"

    async def _update(self, interaction: discord.Interaction):
        embed = interaction.message.embeds[0]
        # 3. field (index 2) = Szavazás (a build_embed így rakja össze)
        embed.set_field_at(2, name="📊 Szavazás", value=self.status(), inline=False)
        await interaction.response.edit_message(embed=embed, view=self)

    @discord.ui.button(label="Nézzük ✅", style=discord.ButtonStyle.success)
    async def watch_btn(self, interaction: discord.Interaction, _):
        self.skip.discard(interaction.user.id)
        self.watch.add(interaction.user.id)
        await self._update(interaction)

    @discord.ui.button(label="Passz ⏭️", style=discord.ButtonStyle.secondary)
    async def skip_btn(self, interaction: discord.Interaction, _):
        self.watch.discard(interaction.user.id)
        self.skip.add(interaction.user.id)
        await self._update(interaction)

# =====================
# IMDB DATASET (STREAMED, NO 403)
# =====================
DATA_DIR = pathlib.Path("imdb_cache")
DATA_DIR.mkdir(exist_ok=True)

BASICS = DATA_DIR / "title.basics.tsv.gz"
RATINGS = DATA_DIR / "title.ratings.tsv.gz"

BASICS_URL = "https://datasets.imdbws.com/title.basics.tsv.gz"
RATINGS_URL = "https://datasets.imdbws.com/title.ratings.tsv.gz"

IMDB_POOL = None

async def download(session: aiohttp.ClientSession, url: str, path: pathlib.Path):
    print(f"[IMDb] Downloading: {url} -> {path}")
    async with session.get(url) as r:
        r.raise_for_status()
        with open(path, "wb") as f:
            async for chunk in r.content.iter_chunked(1024 * 256):
                f.write(chunk)
    print(f"[IMDb] Download complete: {path}")

def build_imdb_pool_streamed(num_votes_min: int = 150_000, pool_size: int = 300) -> list[dict]:
    """
    1) Beolvassa a title.ratings.tsv.gz-t soronként -> kiválasztja a top jelölteket (rating + votes)
    2) Beolvassa a title.basics.tsv.gz-t soronként -> csak a kiválasztott tconst-ok adatait veszi ki
    Ezzel elkerüljük a pandas-os óriás beolvasást.
    """
    print("[IMDb] Building pool (streamed) ...")

    # --- 1) ratings: top jelöltek ---
    candidates = []
    with gzip.open(RATINGS, "rt", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        for row in reader:
            try:
                votes = int(row["numVotes"])
                if votes < num_votes_min:
                    continue
                rating = float(row["averageRating"])
                tconst = row["tconst"]
                candidates.append((rating, votes, tconst))
            except Exception:
                continue

    # rendezés: rating desc, votes desc
    candidates.sort(key=lambda x: (x[0], x[1]), reverse=True)

    # vegyünk többet, mint pool_size, hogy a basics szűrés után is maradjon elég
    top = candidates[:2000]
    top_ids = {t[2] for t in top}

    print(f"[IMDb] Ratings candidates: {len(candidates)} | top_ids: {len(top_ids)}")

    # --- 2) basics: címek felvétele ---
    pool = []
    with gzip.open(BASICS, "rt", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        for row in reader:
            tconst = row.get("tconst")
            if tconst not in top_ids:
                continue
            if row.get("titleType") != "movie":
                continue

            title = row.get("primaryTitle") or "Unknown"
            year = row.get("startYear") or ""
            pool.append({
                "title": title,
                "year": f"({year})" if year else "",
                "url": f"https://www.imdb.com/title/{tconst}/"
            })

            if len(pool) >= pool_size:
                break

    print(f"[IMDb] Pool built: {len(pool)} movies")
    if not pool:
        raise RuntimeError("IMDb pool is empty (dataset parse failed or filters too strict).")
    return pool

async def get_imdb_movie(session: aiohttp.ClientSession):
    global IMDB_POOL

    if IMDB_POOL is None:
        # Letöltés ha nincs meg
        if not RATINGS.exists():
            await download(session, RATINGS_URL, RATINGS)
        if not BASICS.exists():
            await download(session, BASICS_URL, BASICS)

        # Pool építés (CPU munka, de gyorsabb és nem eszi fel a memóriát)
        IMDB_POOL = build_imdb_pool_streamed(num_votes_min=150_000, pool_size=300)

    movie = random.choice(IMDB_POOL)
    # ratinget itt nem számoljuk újra (a pool csak cím+év+link). Egyszerű és gyors.
    movie["rating"] = ""  # opcionális: kihagyjuk
    return movie

# =====================
# SPOTIFY (ROBUST)
# =====================
async def spotify_token(session: aiohttp.ClientSession) -> str:
    if not SPOTIFY_CLIENT_ID or not SPOTIFY_CLIENT_SECRET:
        raise RuntimeError("Hiányzik a SPOTIFY_CLIENT_ID vagy SPOTIFY_CLIENT_SECRET a .env fájlból.")

    auth = base64.b64encode(f"{SPOTIFY_CLIENT_ID}:{SPOTIFY_CLIENT_SECRET}".encode("utf-8")).decode("utf-8")
    headers = {"Authorization": f"Basic {auth}"}

    async with session.post(
        "https://accounts.spotify.com/api/token",
        headers=headers,
        data={"grant_type": "client_credentials"},
    ) as r:
        text = await r.text()
        if r.status != 200:
            raise RuntimeError(f"Spotify token error {r.status}: {text}")
        js = await r.json()

    return js["access_token"]

async def get_spotify_track(session: aiohttp.ClientSession):
    token = await spotify_token(session)
    headers = {"Authorization": f"Bearer {token}"}

    mode = "TOP50" if SPOTIFY_MODE not in ("TOP50", "VIRAL50") else SPOTIFY_MODE
    query = "Top 50 - Global" if mode == "TOP50" else "Viral 50 - Global"

    # 1) playlist keresés
    q = aiohttp.helpers.quote(query)
    search_url = f"https://api.spotify.com/v1/search?q={q}&type=playlist&limit=5"

    async with session.get(search_url, headers=headers) as r:
        raw = await r.text()
        if r.status != 200:
            raise RuntimeError(f"Spotify search error {r.status}: {raw}")
        data = await r.json()

    playlists_obj = data.get("playlists") if isinstance(data, dict) else None
    items = playlists_obj.get("items") if isinstance(playlists_obj, dict) else None
    if not items or not isinstance(items, list):
        raise RuntimeError(f"Spotify search returned no playlists for '{query}'. Response: {data}")

    # válasszunk olyan playlistet, aminek van id-ja
    playlist_id = None
    for pl in items:
        if isinstance(pl, dict) and pl.get("id"):
            playlist_id = pl["id"]
            break
    if not playlist_id:
        raise RuntimeError(f"Spotify search playlists missing id for '{query}'. Items: {items[:2]}")

    # 2) playlist trackek
    url = f"https://api.spotify.com/v1/playlists/{playlist_id}/tracks?limit=50"
    async with session.get(url, headers=headers) as r:
        raw = await r.text()
        if r.status != 200:
            raise RuntimeError(f"Spotify playlist tracks error {r.status}: {raw}")
        data = await r.json()

    items = data.get("items") if isinstance(data, dict) else None
    if not items or not isinstance(items, list):
        raise RuntimeError(f"Spotify playlist response missing items. Response: {data}")

    # track lista, csak valid track dict-ek
    tracks = []
    for it in items:
        if not isinstance(it, dict):
            continue
        t = it.get("track")
        if not isinstance(t, dict):
            continue
        ext = t.get("external_urls")
        if not isinstance(ext, dict) or not ext.get("spotify"):
            continue
        tracks.append(t)

    if not tracks:
        raise RuntimeError("Spotify playlist returned 0 usable tracks (all were None/local/unavailable).")

    track = random.choice(tracks)
    return {
        "name": track.get("name", "Unknown"),
        "artists": ", ".join(a.get("name", "?") for a in track.get("artists", []) if isinstance(a, dict)) or "?",
        "url": track.get("external_urls", {}).get("spotify", ""),
        "mode": mode,
    }



# =====================
# EMBED BUILDER
# =====================
async def build_embed() -> discord.Embed:
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        print("[/today] Fetching IMDb + Spotify ...")
        movie = await get_imdb_movie(session)
        song = await get_spotify_track(session)
        print("[/today] Done.")

    embed = discord.Embed(
        title="📌 Mai ajánló",
        description="Film + zene mára",
        color=discord.Color.blurple(),
    )

    film_value = f"**{movie['title']}** {movie['year']}\n{movie['url']}"
    embed.add_field(name="🎬 Film", value=film_value, inline=False)

    embed.add_field(
        name=f"🎵 Zene (Spotify {song['mode']})",
        value=f"**{song['name']}** — {song['artists']}\n{song['url']}",
        inline=False,
    )

    embed.add_field(
        name="📊 Szavazás",
        value="✅ Nézzük: **0**   ⏭️ Passz: **0**",
        inline=False,
    )

    return embed

# =====================
# DAILY POST
# =====================
async def daily_post():
    if RECO_CHANNEL_ID == 0:
        return
    channel = bot.get_channel(RECO_CHANNEL_ID)
    if channel is None:
        print("⚠️ Nem találom a csatornát: rossz RECO_CHANNEL_ID?")
        return

    try:
        embed = await build_embed()
        await channel.send(embed=embed, view=VoteView())
    except Exception:
        traceback.print_exc()

# =====================
# EVENTS + COMMANDS
# =====================
@bot.event
async def on_ready():
    try:
        await bot.tree.sync()
    except Exception:
        traceback.print_exc()

    if not scheduler.running:
        scheduler.add_job(daily_post, CronTrigger(hour=POST_HOUR, minute=POST_MINUTE))
        scheduler.start()

    print(f"✅ Bejelentkezve: {bot.user} | Napi poszt: {POST_HOUR:02d}:{POST_MINUTE:02d} Europe/Budapest")

@bot.tree.command(name="today", description="Mai film + zene ajánló (szavazással)")
async def today(interaction: discord.Interaction):
    await interaction.response.defer(thinking=True)
    try:
        embed = await build_embed()
        await interaction.followup.send(embed=embed, view=VoteView())
    except Exception as e:
        traceback.print_exc()
        await interaction.followup.send(f"⚠️ Hiba: `{type(e).__name__}: {e}`")

# =====================
# START
# =====================
if not DISCORD_TOKEN:
    raise RuntimeError("Hiányzik a DISCORD_TOKEN a .env fájlból.")

bot.run(DISCORD_TOKEN)
