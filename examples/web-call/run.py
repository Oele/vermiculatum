"""Opens the web-call page in a headless browser and prints what it logs.

usage: run.py PAGE_URL HOMESERVER USERNAME PASSWORD ROOM_ID [SECONDS]
"""
import sys
import time
from urllib.parse import urlencode

from playwright.sync_api import sync_playwright

page_url, homeserver, username, password, room = sys.argv[1:6]
seconds = sys.argv[6] if len(sys.argv) > 6 else "15"
query = urlencode({"homeserver": homeserver, "username": username, "password": password, "room": room, "seconds": seconds})
result = None


def on_console(message):
    global result
    text = message.text
    if "[web-call]" in text or message.type == "error":
        print(f"{time.strftime('%H:%M:%S')} {message.type}: {text[:300]}", flush=True)
    if text.startswith(("[web-call] error", "[web-call] failed:")):
        result = 1
    elif "[web-call] end" in text and result is None:
        result = 0


def on_page_error(error):
    global result
    print("page error:", str(error)[:300], flush=True)
    result = 1


with sync_playwright() as p:
    browser = p.chromium.launch()
    page = browser.new_page()
    page.on("console", on_console)
    page.on("pageerror", on_page_error)
    page.goto(f"{page_url}#{query}")
    deadline = time.time() + int(seconds) + 60
    while result is None and time.time() < deadline:
        page.wait_for_timeout(500)
    browser.close()

sys.exit("Timed out waiting for the call to finish." if result is None else result)
