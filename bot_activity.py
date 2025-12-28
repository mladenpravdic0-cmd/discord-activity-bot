import os
import time
import sqlite3
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import discord
from discord import app_commands
from discord.ext import commands, tasks

# ======================
# KONFIGURACIJA
# ======================
TZ = ZoneInfo("Europe/Zagreb")

CHAT_WINDOW_MINUTES_DEFAULT = 60         # "chat aktivan" = pisao u zadnjih X min
SNAPSHOT_EVERY_SECONDS = 300             # snapshot svakih 5 min

DB_PATH = "activity.sqlite3"

TOKEN = os.getenv("DISCORD_BOT_TOKEN")
# preporučeno: stavi tvoj guild id radi bržeg sync-a komandi
GUILD_ID = int(os.getenv("DISCORD_GUILD_ID", "0"))

# ======================
# INTENTS
# ======================
intents = discord.Intents.default()
intents.guilds = True
intents.voice_states = True
intents.messages = True
intents.message_content = True  # uključi i u Discord Developer Portal

# ======================
# POMOĆNE FUNKCIJE
# ======================
def now_ts() -> int:
    return int(time.time())

def dt_now_local() -> datetime:
    return datetime.now(TZ)

def to_local(ts: int) -> datetime:
    return datetime.fromtimestamp(ts, tz=TZ)

def day_bounds_local(date_yyyy_mm_dd: str | None):
    """
    Vrati (start_ts, end_ts) za lokalni dan u TZ (Europe/Zagreb).
    """
    if date_yyyy_mm_dd:
        day = datetime.strptime(date_yyyy_mm_dd, "%Y-%m-%d").replace(tzinfo=TZ)
    else:
        day = dt_now_local().replace(hour=0, minute=0, second=0, microsecond=0)
    start = day.replace(hour=0, minute=0, second=0, microsecond=0)
    end = start + timedelta(days=1)
    return int(start.timestamp()), int(end.timestamp()), start.date().isoformat()

def fmt_seconds(sec: int) -> str:
    if sec < 60:
        return f"{sec}s"
    m, s = divmod(sec, 60)
    if m < 60:
        return f"{m}m {s}s"
    h, m = divmod(m, 60)
    return f"{h}h {m}m"

@dataclass
class VoiceSession:
    joined_ts: int

# ======================
# BOT
# ======================
class ActivityBot(commands.Bot):
    def __init__(self):
        super().__init__(command_prefix="!", intents=intents)

        self.db: sqlite3.Connection | None = None

        # message activity
        self.last_message_ts: dict[int, float] = {}
        self.message_events = defaultdict(deque)  # user_id -> deque[timestamp]

        # voice session tracking (in-memory open sessions)
        self.voice_open_sessions: dict[tuple[int, int], VoiceSession] = {}
        # key: (guild_id, user_id) -> joined_ts

    async def setup_hook(self):
        self.db = sqlite3.connect(DB_PATH)
        self.db.execute("PRAGMA journal_mode=WAL;")
        self.db.execute("PRAGMA synchronous=NORMAL;")

        # snapshots
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS snapshots (
                ts INTEGER NOT NULL,
                guild_id INTEGER NOT NULL,
                voice_count INTEGER NOT NULL,
                chat_count INTEGER NOT NULL,
                union_count INTEGER NOT NULL
            )
        """)
        self.db.execute("CREATE INDEX IF NOT EXISTS idx_snapshots_guild_ts ON snapshots(guild_id, ts)")

        # voice sessions (za kvalitetu)
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS voice_sessions (
                guild_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                join_ts INTEGER NOT NULL,
                leave_ts INTEGER NOT NULL,
                duration_sec INTEGER NOT NULL
            )
        """)
        self.db.execute("CREATE INDEX IF NOT EXISTS idx_voice_guild_join ON voice_sessions(guild_id, join_ts)")
        self.db.execute("CREATE INDEX IF NOT EXISTS idx_voice_guild_user ON voice_sessions(guild_id, user_id)")

        self.db.commit()

        # Slash sync
        if GUILD_ID:
            guild = discord.Object(id=GUILD_ID)
            self.tree.copy_global_to(guild=guild)
            await self.tree.sync(guild=guild)
        else:
            await self.tree.sync()

        if not self.snapshot_loop.is_running():
            self.snapshot_loop.start()

    # ---------- CHAT HELPERS ----------
    def _prune_old_message_maps(self, window_minutes: int):
        cutoff = time.time() - (window_minutes * 60)

        # last_message_ts
        for uid in list(self.last_message_ts.keys()):
            if self.last_message_ts[uid] < cutoff:
                del self.last_message_ts[uid]

        # message_events
        empty_users = []
        for uid, dq in self.message_events.items():
            while dq and dq[0] < cutoff:
                dq.popleft()
            if not dq:
                empty_users.append(uid)
        for uid in empty_users:
            del self.message_events[uid]

    def get_chat_user_ids(self, window_minutes: int) -> set[int]:
        self._prune_old_message_maps(window_minutes)
        cutoff = time.time() - (window_minutes * 60)
        return {uid for uid, ts in self.last_message_ts.items() if ts >= cutoff}

    def get_top_chatters(self, window_minutes: int, limit: int = 10):
        self._prune_old_message_maps(window_minutes)
        cutoff = time.time() - (window_minutes * 60)

        counts = []
        for uid, dq in self.message_events.items():
            # dq je već očišćen, ali brojimo sve >= cutoff
            c = 0
            for t in dq:
                if t >= cutoff:
                    c += 1
            if c > 0:
                counts.append((uid, c))

        counts.sort(key=lambda x: x[1], reverse=True)
        return counts[:limit]

    # ---------- VOICE HELPERS ----------
    def get_voice_user_ids(self, guild: discord.Guild) -> set[int]:
        voice_ids = set()
        for vc in guild.voice_channels:
            for m in vc.members:
                if not m.bot:
                    voice_ids.add(m.id)
        return voice_ids

    # ---------- COUNTS ----------
    def compute_counts_for_guild(self, guild: discord.Guild, chat_window_minutes: int) -> tuple[int, int, int]:
        voice_ids = self.get_voice_user_ids(guild)
        chat_ids = self.get_chat_user_ids(chat_window_minutes)
        union_ids = voice_ids | chat_ids
        return (len(voice_ids), len(chat_ids), len(union_ids))

    # ---------- DB ----------
    def insert_snapshot(self, guild_id: int, voice_count: int, chat_count: int, union_count: int):
        ts = now_ts()
        self.db.execute(
            "INSERT INTO snapshots (ts, guild_id, voice_count, chat_count, union_count) VALUES (?, ?, ?, ?, ?)",
            (ts, guild_id, voice_count, chat_count, union_count)
        )
        self.db.commit()

    def insert_voice_session(self, guild_id: int, user_id: int, join_ts: int, leave_ts: int):
        dur = max(0, int(leave_ts - join_ts))
        if dur <= 0:
            return
        self.db.execute(
            "INSERT INTO voice_sessions (guild_id, user_id, join_ts, leave_ts, duration_sec) VALUES (?, ?, ?, ?, ?)",
            (guild_id, user_id, join_ts, leave_ts, dur)
        )
        self.db.commit()


bot = ActivityBot()

# ======================
# EVENTS
# ======================
@bot.event
async def on_ready():
    print(f"Ulogiran kao {bot.user} (ID: {bot.user.id})")

@bot.event
async def on_message(message: discord.Message):
    if message.author.bot or not message.guild:
        return

    ts = time.time()
    uid = message.author.id

    bot.last_message_ts[uid] = ts
    bot.message_events[uid].append(ts)

    await bot.process_commands(message)

@bot.event
async def on_voice_state_update(member: discord.Member, before: discord.VoiceState, after: discord.VoiceState):
    if member.bot or not member.guild:
        return

    guild_id = member.guild.id
    user_id = member.id
    key = (guild_id, user_id)

    was_in = before.channel is not None
    is_in = after.channel is not None

    # ušao u voice
    if (not was_in) and is_in:
        bot.voice_open_sessions[key] = VoiceSession(joined_ts=now_ts())
        return

    # izašao iz voice
    if was_in and (not is_in):
        sess = bot.voice_open_sessions.pop(key, None)
        if sess:
            bot.insert_voice_session(guild_id, user_id, sess.joined_ts, now_ts())
        return

    # promjena kanala (channel switch) -> zatvori session i otvori novu
    if was_in and is_in and (before.channel.id != after.channel.id):
        sess = bot.voice_open_sessions.get(key)
        if sess:
            bot.insert_voice_session(guild_id, user_id, sess.joined_ts, now_ts())
        bot.voice_open_sessions[key] = VoiceSession(joined_ts=now_ts())

# ======================
# SNAPSHOT LOOP
# ======================
@tasks.loop(seconds=SNAPSHOT_EVERY_SECONDS)
async def snapshot_loop():
    for guild in bot.guilds:
        try:
            voice_count, chat_count, union_count = bot.compute_counts_for_guild(
                guild, CHAT_WINDOW_MINUTES_DEFAULT
            )
            bot.insert_snapshot(guild.id, voice_count, chat_count, union_count)
        except Exception as e:
            print(f"[snapshot] Greška za guild {guild.id}: {e}")

bot.snapshot_loop = snapshot_loop

# ======================
# SLASH COMMANDS
# ======================
@bot.tree.command(name="stats", description="Trenutna aktivnost: voice + chat (zadnjih X min) + unija")
@app_commands.describe(chat_minutes="Koliko minuta unazad gledamo poruke (default 60)")
async def stats(interaction: discord.Interaction, chat_minutes: int = CHAT_WINDOW_MINUTES_DEFAULT):
    guild = interaction.guild
    if not guild:
        return await interaction.response.send_message("Ova komanda radi samo na serveru.", ephemeral=True)

    chat_minutes = max(5, min(chat_minutes, 24 * 60))
    voice_count, chat_count, union_count = bot.compute_counts_for_guild(guild, chat_minutes)

    await interaction.response.send_message(
        f"**Trenutno aktivni**\n"
        f"🎙️ Voice: **{voice_count}**\n"
        f"💬 Chat (zadnjih {chat_minutes} min): **{chat_count}**\n"
        f"✅ Unija (voice OR chat): **{union_count}**"
    )

@bot.tree.command(name="top", description="Top chat aktivni u zadnjih N minuta (po broju poruka)")
@app_commands.describe(minutes="Vremenski prozor u minutama (npr. 60, 180, 1440)", limit="Koliko korisnika prikazati (max 20)")
async def top(interaction: discord.Interaction, minutes: int = 60, limit: int = 10):
    guild = interaction.guild
    if not guild:
        return await interaction.response.send_message("Ova komanda radi samo na serveru.", ephemeral=True)

    minutes = max(5, min(minutes, 24 * 60))
    limit = max(1, min(limit, 20))

    top_list = bot.get_top_chatters(minutes, limit=limit)
    if not top_list:
        return await interaction.response.send_message(f"Nema poruka u zadnjih **{minutes}** min.", ephemeral=True)

    lines = []
    for i, (uid, cnt) in enumerate(top_list, start=1):
        member = guild.get_member(uid)
        mention = member.mention if member else f"`{uid}`"
        lines.append(f"**{i}.** {mention} — **{cnt}** poruka")

    await interaction.response.send_message(
        f"**Top chat aktivni (zadnjih {minutes} min)**\n" + "\n".join(lines)
    )

@bot.tree.command(name="avg24h", description="Prosjek i peak unije zadnjih 24h (iz snapshotova)")
async def avg24h(interaction: discord.Interaction):
    guild = interaction.guild
    if not guild:
        return await interaction.response.send_message("Ova komanda radi samo na serveru.", ephemeral=True)

    since_ts = now_ts() - 24 * 3600
    cur = bot.db.execute(
        """
        SELECT AVG(union_count), MAX(union_count), COUNT(*)
        FROM snapshots
        WHERE guild_id = ? AND ts >= ?
        """,
        (guild.id, since_ts)
    )
    avg_union, max_union, samples = cur.fetchone()

    if not samples:
        return await interaction.response.send_message(
            "Nema dovoljno podataka (snapshotovi).",
            ephemeral=True
        )

    await interaction.response.send_message(
        f"**Zadnjih 24h (unija)**\n"
        f"📈 Prosjek: **{avg_union:.2f}**\n"
        f"🏔️ Peak: **{max_union}**\n"
        f"🧪 Uzorci: **{samples}** (svakih {SNAPSHOT_EVERY_SECONDS//60} min)"
    )

@bot.tree.command(name="avgday", description="Prosjek i peak unije za datum (YYYY-MM-DD) po Europe/Zagreb")
@app_commands.describe(date="Datum u formatu YYYY-MM-DD (npr. 2025-12-28)")
async def avgday(interaction: discord.Interaction, date: str):
    guild = interaction.guild
    if not guild:
        return await interaction.response.send_message("Ova komanda radi samo na serveru.", ephemeral=True)

    try:
        start_ts, end_ts, _ = day_bounds_local(date)
    except ValueError:
        return await interaction.response.send_message("Krivi format. Koristi YYYY-MM-DD.", ephemeral=True)

    cur = bot.db.execute(
        """
        SELECT AVG(union_count), MAX(union_count), COUNT(*)
        FROM snapshots
        WHERE guild_id = ? AND ts >= ? AND ts < ?
        """,
        (guild.id, start_ts, end_ts)
    )
    avg_union, max_union, samples = cur.fetchone()

    if not samples:
        return await interaction.response.send_message("Nema snapshotova za taj datum.", ephemeral=True)

    await interaction.response.send_message(
        f"**{date} (unija)**\n"
        f"📈 Prosjek: **{avg_union:.2f}**\n"
        f"🏔️ Peak: **{max_union}**\n"
        f"🧪 Uzorci: **{samples}**"
    )

# ----------------------
# /trend
# ----------------------
@bot.tree.command(name="trend", description="Trend aktivnosti: zadnjih 24h vs prethodnih 24h (unija)")
async def trend(interaction: discord.Interaction):
    guild = interaction.guild
    if not guild:
        return await interaction.response.send_message("Ova komanda radi samo na serveru.", ephemeral=True)

    t_now = now_ts()
    a_start = t_now - 24 * 3600
    b_start = t_now - 48 * 3600
    b_end = a_start

    cur_a = bot.db.execute(
        "SELECT AVG(union_count), COUNT(*) FROM snapshots WHERE guild_id = ? AND ts >= ?",
        (guild.id, a_start)
    )
    avg_a, n_a = cur_a.fetchone()

    cur_b = bot.db.execute(
        "SELECT AVG(union_count), COUNT(*) FROM snapshots WHERE guild_id = ? AND ts >= ? AND ts < ?",
        (guild.id, b_start, b_end)
    )
    avg_b, n_b = cur_b.fetchone()

    if not n_a or not n_b or avg_a is None or avg_b is None:
        return await interaction.response.send_message(
            "Nema dovoljno snapshotova za usporedbu zadnjih 48h.",
            ephemeral=True
        )

    if avg_b == 0:
        pct = None
    else:
        pct = ((avg_a - avg_b) / avg_b) * 100.0

    arrow = "🔼" if (pct is not None and pct >= 0) else "🔽"
    pct_txt = "n/a" if pct is None else f"{pct:+.1f}%"

    await interaction.response.send_message(
        f"**Trend (unija)**\n"
        f"⏱️ Zadnjih 24h prosjek: **{avg_a:.2f}** ({n_a} uzoraka)\n"
        f"⏱️ Prethodnih 24h prosjek: **{avg_b:.2f}** ({n_b} uzoraka)\n"
        f"{arrow} Promjena: **{pct_txt}**"
    )

# ----------------------
# /voice_quality
# ----------------------
@bot.tree.command(name="voice_quality", description="Voice kvaliteta za danas ili datum (Europe/Zagreb)")
@app_commands.describe(date="Opcionalno: YYYY-MM-DD. Ako prazno -> danas.", min_session_seconds="Ignoriraj sessione kraće od X sekundi (default 30)")
async def voice_quality(interaction: discord.Interaction, date: str | None = None, min_session_seconds: int = 30):
    guild = interaction.guild
    if not guild:
        return await interaction.response.send_message("Ova komanda radi samo na serveru.", ephemeral=True)

    try:
        start_ts, end_ts, day_label = day_bounds_local(date)
    except ValueError:
        return await interaction.response.send_message("Krivi format datuma. Koristi YYYY-MM-DD.", ephemeral=True)

    min_session_seconds = max(0, min(min_session_seconds, 3600))

    cur = bot.db.execute(
        """
        SELECT
            COUNT(*) AS sessions,
            COUNT(DISTINCT user_id) AS uniq_users,
            COALESCE(SUM(duration_sec), 0) AS total_sec,
            COALESCE(AVG(duration_sec), 0) AS avg_sec
        FROM voice_sessions
        WHERE guild_id = ?
          AND join_ts >= ?
          AND join_ts < ?
          AND duration_sec >= ?
        """,
        (guild.id, start_ts, end_ts, min_session_seconds)
    )
    sessions, uniq_users, total_sec, avg_sec = cur.fetchone()

    if sessions == 0:
        return await interaction.response.send_message(
            f"Nema zabilježenih voice sessiona za **{day_label}** (min session {min_session_seconds}s).",
            ephemeral=True
        )

    # prosječno vrijeme u voiceu po useru
    avg_per_user = int(total_sec / uniq_users) if uniq_users else 0

    await interaction.response.send_message(
        f"**Voice kvaliteta — {day_label}**\n"
        f"👥 Unikatnih u voiceu: **{uniq_users}**\n"
        f"🎛️ Broj sessiona: **{sessions}** (min {min_session_seconds}s)\n"
        f"⏳ Ukupno voice vremena: **{fmt_seconds(int(total_sec))}**\n"
        f"📏 Prosječna duljina sessiona: **{fmt_seconds(int(avg_sec))}**\n"
        f"🧮 Prosječno voice po useru: **{fmt_seconds(avg_per_user)}**"
    )

# ----------------------
# /dead_hours
# ----------------------
@bot.tree.command(name="dead_hours", description="Sati dana kad je server 'mrtav' (unija < threshold) u zadnjih N dana")
@app_commands.describe(days="Koliko dana unazad (default 7)", threshold="Mrtvo ako je unija < threshold (default 2)", min_samples="Minimalno uzoraka po satu (default 5)")
async def dead_hours(interaction: discord.Interaction, days: int = 7, threshold: int = 2, min_samples: int = 5):
    guild = interaction.guild
    if not guild:
        return await interaction.response.send_message("Ova komanda radi samo na serveru.", ephemeral=True)

    days = max(1, min(days, 60))
    threshold = max(1, min(threshold, 50))
    min_samples = max(1, min(min_samples, 200))

    since_ts = int((dt_now_local() - timedelta(days=days)).timestamp())

    cur = bot.db.execute(
        """
        SELECT ts, union_count
        FROM snapshots
        WHERE guild_id = ? AND ts >= ?
        """,
        (guild.id, since_ts)
    )
    rows = cur.fetchall()
    if not rows:
        return await interaction.response.send_message("Nema snapshotova za taj period.", ephemeral=True)

    # po satu (0-23): (dead_count, total_count)
    dead = [0] * 24
    total = [0] * 24

    for ts, union_count in rows:
        hour = to_local(int(ts)).hour
        total[hour] += 1
        if union_count < threshold:
            dead[hour] += 1

    # odaberi “dead hours” gdje je >= 90% uzoraka mrtvo i dovoljno uzoraka
    picked = []
    for h in range(24):
        if total[h] >= min_samples:
            ratio = dead[h] / total[h] if total[h] else 0
            if ratio >= 0.90:
                picked.append((h, ratio, dead[h], total[h]))

    if not picked:
        # fallback: pokaži top 5 “najmrtvijih”
        candidates = []
        for h in range(24):
            if total[h] >= min_samples:
                ratio = dead[h] / total[h]
                candidates.append((h, ratio, dead[h], total[h]))
        candidates.sort(key=lambda x: x[1], reverse=True)
        top5 = candidates[:5]

        if not top5:
            return await interaction.response.send_message(
                "Nema dovoljno uzoraka po satima (pokušaj smanjiti min_samples).",
                ephemeral=True
            )

        lines = []
        for h, ratio, d, t in top5:
            lines.append(f"**{h:02d}:00–{(h+1)%24:02d}:00** — mrtvo {ratio*100:.1f}% ({d}/{t})")

        return await interaction.response.send_message(
            f"**Najmrtviji sati (zadnjih {days} dana)**\n"
            f"Definicija: unija < **{threshold}**, min_samples={min_samples}\n"
            + "\n".join(lines)
        )

    picked.sort(key=lambda x: (-x[1], x[0]))
    lines = []
    for h, ratio, d, t in picked:
        lines.append(f"**{h:02d}:00–{(h+1)%24:02d}:00** — mrtvo {ratio*100:.1f}% ({d}/{t})")

    await interaction.response.send_message(
        f"**Dead hours (zadnjih {days} dana)**\n"
        f"Definicija: unija < **{threshold}**, min_samples={min_samples}\n"
        + "\n".join(lines)
    )

# ======================
# RUN
# ======================
if __name__ == "__main__":
    if not TOKEN:
        raise RuntimeError("Postavi DISCORD_BOT_TOKEN (env var).")
    bot.run(TOKEN)
