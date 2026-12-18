"""Notifikasi kegagalan: selalu tulis ke data/alerts.log dan stdout;
kirim ke Telegram bila TELEGRAM_BOT_TOKEN dan TELEGRAM_CHAT_ID diisi."""
import os
from datetime import datetime
import requests
from src import config


def alert(message, run_id=None):
    line = f"{datetime.now().isoformat(timespec='seconds')} ALERT run={run_id or '-'} {message}"
    print(line, flush=True)
    with open(config.path("alerts.log"), "a", encoding="utf-8") as f:
        f.write(line + "\n")
    tok, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if tok and chat:
        try:
            requests.post(f"https://api.telegram.org/bot{tok}/sendMessage",
                          json={"chat_id": chat, "text": line}, timeout=5)
        except requests.RequestException as e:
            print(f"(notifikasi Telegram gagal: {e})", flush=True)
