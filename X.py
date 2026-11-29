import asyncio
import random
import logging
import time
from dataclasses import dataclass
from typing import List
from instagrapi import Client
from instagrapi.exceptions import (
    PleaseWaitFewMinutes,
    RateLimitError,
    ChallengeRequired,
    FeedbackRequired,
    LoginRequired,
)

logging.basicConfig(level=logging.CRITICAL)

@dataclass
class Config:
    WORKERS_PER_ACCOUNT: int = 4        # concurrent send tasks per session
    BURST_SIZE: int = 5                 # msgs before a cooldown window
    BURST_GAP: float = 0.0              # 0 = fire back-to-back inside a burst
    COOLDOWN: float = 0.35              # seconds after each burst
    COOLDOWN_JITTER: float = (0.05, 0.25)
    MAX_MSG_PER_MIN_PER_ACCOUNT: int = 180   # hard cap
    BACKOFF_ON_RATE: float = 30.0
    BACKOFF_ON_FEEDBACK: float = 120.0
    BLANK_LINES: int = 30

CFG = Config()

SESSION_IDS = [
    "52474235305%3A3jRjnHc5uKeQTH%3A29%3AAYkbhDqLBAhMZo0gCfM95ETo3opDLuCauc4LNVyahg",
    "49024405177%3Aldqfb0wjEb3n7Q%3A11%3AAYkU3Qw7crJdhFvNUTZ3zvVkkyQJvWWpuJNJOtydYw"
]

EMOJIS = ["💀","🔥","😈","⚠️","☠️","🩸","⚡","🕷️","💢","🌀","💣","🪓","❄️","🤬","👹","👺","😡","🤡","👿","🖤","❤️‍🔥","💔","🗡️","🔪","⛓️","🕸️","🌑","🌪️","🌋","💥","☄️","🌩️","🦂","🐍","🦇","🐺","🦈","🐉","👁️","🫀","🧿","🔱","♠️","♣️","♦️","🃏","🎭","🩶","⚔️","🛡️","🚬","🔗","🔮","🕯️","🌹","🥀","🌘","🌒","🌌","✨","💫","🌟","⭐"]

stop_event = asyncio.Event()

class RateGovernor:
    def __init__(self, max_per_min: int):
        self.max_per_min = max_per_min
        self.window: List[float] = []

    async def acquire(self):
        while True:
            now = time.monotonic()
            self.window = [t for t in self.window if now - t < 60.0]
            if len(self.window) < self.max_per_min:
                self.window.append(now)
                return
            await asyncio.sleep(0.5)

def payload(hater: str) -> str:
    # Emoji evaluated dynamically inside payload() on every call so it rotates continuously
    line = (
        f" ▒▓█▇▅▃▂ 𒐫 DOWNLOADING {hater} MOM CUDAI... ▲ 999.9 MB/s (ULTRA FAST) "
        f"█▒▒▒▒▒▒▒▒▒ 10% (Starting...) 𒐫 ▂▃▅▇█▓▒ ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓ "
        f"{hater} 𝐓ʀʏ माँ 𝐊ᴜᴛɪʏᴀ 𝐁ᴀɴᴀᴋᴇ 𝐏ᴇʟᴜ 𝐑ᴇxɪ 𝐈ꜱ 𝐔ʀ 𝐆ᴏᴅ -({random.choice(EMOJIS)}) "
        f"▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓ 𒐫 {hater} MOM CUDAI ██████████ 100% (DONE BY REXI) 𒐫"
    )
    return "\n\n\n".join([line] * CFG.BLANK_LINES)

def fetch_account_groups_api(session: str) -> List[dict]:
    groups: List[dict] = []
    try:
        cl = Client()
        cl.login_by_sessionid(session)
        threads = cl.direct_threads(amount=30)
        for t in threads:
            if len(t.users) >= 2:
                name = t.thread_title or ", ".join(u.username for u in t.users[:3])
                groups.append({"name": name, "id": t.id})
    except Exception:
        pass
    return groups

async def blaster_worker(
    shared_client: Client,
    thread_id: str,
    hater: str,
    account_idx: int,
    worker_idx: int,
    gov: RateGovernor,
):
    """Reuses a single logged-in Client instance across workers to prevent concurrent Instagram API login limits."""
    sent = 0
    print(f"   [+] Acct #{account_idx} worker {worker_idx} online")

    while not stop_event.is_set():
        try:
            await gov.acquire()
            # Generate fresh payload per message so emojis rotate dynamically on every send
            current_msg = payload(hater)
            await asyncio.to_thread(shared_client.direct_send, current_msg, thread_ids=[thread_id])
            sent += 1
            print(f"   [REXI] A#{account_idx} w{worker_idx} msg#{sent}")

            if sent % CFG.BURST_SIZE == 0:
                cooldown = CFG.COOLDOWN + random.uniform(*CFG.COOLDOWN_JITTER)
                await asyncio.sleep(cooldown)
            elif CFG.BURST_GAP > 0:
                await asyncio.sleep(CFG.BURST_GAP)

        except RateLimitError:
            print(f"   [!] A#{account_idx} w{worker_idx} rate-limited, backoff {CFG.BACKOFF_ON_RATE}s")
            await asyncio.sleep(CFG.BACKOFF_ON_RATE + random.uniform(0, 5))
        except FeedbackRequired:
            print(f"   [!] A#{account_idx} w{worker_idx} soft-block, backoff {CFG.BACKOFF_ON_FEEDBACK}s")
            await asyncio.sleep(CFG.BACKOFF_ON_FEEDBACK + random.uniform(0, 15))
        except (PleaseWaitFewMinutes, ChallengeRequired, LoginRequired) as e:
            print(f"   [!] A#{account_idx} w{worker_idx} session dead: {type(e).__name__}")
            return
        except Exception as err:
            print(f"   [!] A#{account_idx} w{worker_idx} err: {err}")
            await asyncio.sleep(1.5)

async def account_runner(session: str, thread_id: str, hater: str, account_idx: int):
    """Initializes the client once per account session and shares it across worker tasks."""
    cl = Client()
    try:
        await asyncio.to_thread(cl.login_by_sessionid, session)
    except Exception as e:
        print(f"   [!] Account #{account_idx} session login failed: {e}")
        return

    gov = RateGovernor(CFG.MAX_MSG_PER_MIN_PER_ACCOUNT)

    workers = [
        asyncio.create_task(
            blaster_worker(cl, thread_id, hater, account_idx, w, gov)
        )
        for w in range(CFG.WORKERS_PER_ACCOUNT)
    ]
    await asyncio.gather(*workers)

async def async_main():
    print(r"""
╭━━━━━━━━━━━━━━━━━━━━━━━━━━━╮
        𓆩 REXI SPAMMER v2 𓆪
     ★ PARALLEL BURST ENGINE ★
╰━━━━━━━━━━━━━━━━━━━━━━━━━━━╯
    """)

    valid_sessions = [s.strip() for s in SESSION_IDS if s.strip() and "YOUR_SESSION_ID" not in s]
    if not valid_sessions:
        print("   [!] Add session IDs into SESSION_IDS first.")
        return

    hater = input("   💀  Enter Target Name : ").strip() or "REHAN"

    print("\n   [i] Fetching group chats across valid sessions...")
    chats = []
    for session in valid_sessions:
        chats = await asyncio.to_thread(fetch_account_groups_api, session)
        if chats:
            break

    if not chats:
        print("   [!] No group chats found on any session. Check your session IDs.")
        return

    print("\n   ────────────── GROUP CHATS ──────────────")
    for idx, chat in enumerate(chats, 1):
        print(f"   ({idx}) {chat['name']}")
    print("   ─────────────────────────────────────────")

    sel = input("   🎯 Select GC Number : ").strip()
    try:
        i = int(sel) - 1
        if not (0 <= i < len(chats)):
            print("\n   [!] Invalid selection.\n"); return
        target_thread_id = chats[i]["id"]
        target_name = chats[i]["name"]
    except ValueError:
        print("\n   [!] Enter a number.\n"); return

    print(f"""
   ────────────── CONFIG ──────────────
   💀  Hater      : {hater}
   🎯  Target GC  : {target_name}
   ⚡  Sessions   : {len(valid_sessions)} active bots
   🚀  Workers    : {CFG.WORKERS_PER_ACCOUNT} per session = {CFG.WORKERS_PER_ACCOUNT * len(valid_sessions)} parallel threads
   📊  Rate cap   : {CFG.MAX_MSG_PER_MIN_PER_ACCOUNT} msg/min/account
   🛡️  Anti-ban   : jittered cooldown + rate governor + session reuse
   ────────────────────────────────────
    """)

    print("   [+] Blasting with ALL sessions. Ctrl+C to stop.\n")

    tasks = [
        asyncio.create_task(account_runner(s, target_thread_id, hater, idx + 1))
        for idx, s in enumerate(valid_sessions)
    ]
    try:
        await asyncio.gather(*tasks)
    except KeyboardInterrupt:
        stop_event.set()

if __name__ == "__main__":
    try:
        asyncio.run(async_main())
    except KeyboardInterrupt:
        pass
