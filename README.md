# Testimony Wall

Two programs run together, started by one command:

    pip install -r requirements.txt
    PUBLIC_URL=https://your-address.example OPERATOR_PIN=1234 python server.py

- **server.py** is the front door. It serves the phone page and its tiny API (fast, built for thousands of phones at once)
  and passes everything else through to Streamlit.
- **app.py** is the Streamlit app: the projected screen and the admin console. It is started by server.py on an internal port.
- **core.py** holds the database setup and text paging that both programs share.

## Pages
- `/?view=submit` (or `/share`)  phones: Share a testimony, with a big Cheer button fixed at the bottom for reactions. The QR code opens this. Light, no Streamlit session per phone.
- `/?view=screen`    the projected screen (press F11).
- `/?view=operator`  the admin console (Queue, Screen, Categories, Data).
- `/?view=classic`   the old Streamlit phone page, kept as a fallback.

## Railway
- Start command (Procfile): `python server.py`. Railway sets PORT for you.
- Variables: `PUBLIC_URL` (https address), `OPERATOR_PIN`, `TESTIMONY_DB=/data/testimonies.db`, `BACKUP_DIR=/data/backups`.
  Optional: `LOADTEST_KEY` so loadtest.py can flag its messages as simulated.
- Keep ONE instance and a volume on `/data`.
- You no longer need the --server.enableCORS / enableXsrfProtection flags: server.py sets what Streamlit needs.

## How it copes with thousands of phones
- Submissions: each phone sends one small request. The server gathers requests that arrive together and saves them in one
  database transaction (up to 500 at a time), keeping arrival order. A retried request is never saved twice.
- Reactions: phones send a small batch about once a second. The server adds them up in memory and writes one row per kind
  every half second. The screen draws at most 10 new emojis per half second however many phones tap.
- Limits that protect the system: one submission per phone every 20 s, one reaction request per phone every 0.7 s,
  at most 8 taps per request, a size limit on every request. Limits are per phone (not per Wi-Fi address), because a
  whole congregation shares one address.
- If the server is busy, the phone page retries by itself after a random pause, so phones do not all retry together.
- The Reactions switch in the admin page still turns reactions off for everyone within seconds.

## Stress test page
Open `https://your-app.up.railway.app/stress`. It is private: it only works with the key you set in the `LOADTEST_KEY` variable
(if the variable is not set, the page is switched off). Pick how many phones (100, 500, 1000, 4000 or any number up to 5000)
and when they fire:
- **All at the same instant**: a 3-2-1 countdown, then every phone sends in the same moment.
- **Synced start across devices**: open the page on several devices, tap Fire on each, and they all send on the same
  10-second mark of the server clock (within a few milliseconds of each other).
- **Spread out**: phones send at random moments over the seconds you choose.
Every message is flagged as simulated; the page has a button to remove them, and so does the admin page.
One browser can only send about 100 to 250 requests truly in parallel; use several devices, or loadtest.py, for harder tests.

## Running the show
- **Thank-you slide** (Queue tab): switch it off and each testimony goes straight to the next, with no pause and no blank screen.
- **On screen now** (Queue tab): "Shorter by 10 s", "Shorter by 5 s" and "Add 5 s" change only the part showing right now. They can never skip
  several testimonies, and pressing them over and over is safe. The panel also shows about how many seconds are left.
- **Next testimony** skips the one on screen. **Pause** freezes the clock.
- **Reading pace** changes how long every testimony stays up.
- A testimony is marked as live in one step and can never be shown twice. Long testimonies are split into parts that never lose or repeat words.

## Why the projector no longer shows "Cached ForwardMsg MISS"
Streamlit keeps large messages in a cache and sends short references to them. The projector page used to send big pictures
(the backdrop art, your logo, the QR code) inside every refresh, so it lived on that cache, and a missed reference shows a
"Connection error" box. Now:
- Pictures are small files in the `static` folder that the browser downloads once and keeps. The biggest message the screen sends is now under 1 KB
  and the whole page uses about 7 KB per second.
- Streamlit's message cache is switched off (`--global.minCachedMessageSize`, set by server.py and in `.streamlit/config.toml`).
- If an error box ever does appear on the projector page, the page reloads itself within a few seconds. (This repair is added by server.py.)
- The `static` folder is created for you. The files inside are made automatically; you do not need to commit them.

## Keeping the projector steady during big bursts
- The screen never waits more than 2 seconds for the database, and if it is busy it keeps showing what it has instead of an error.
- The screen's clock is read only after it has the database, so waiting can never shorten a testimony.
- Submissions are prepared first and saved in short batches, so the screen is never kept waiting.
- The ranking meter updates at most every 4 seconds and has its own layer, so its changing numbers never redraw the testimony.
- At most 24 reaction emojis are on screen at once.
- With thousands of testimonies waiting, the admin page lists only the first 10 and refreshes every 3 seconds.
- Run the stress page from a different device than the projector, and keep the admin page closed during very large tests.

## Testing it from a computer
    pip install aiohttp
    python loadtest.py https://your-app.up.railway.app 4000 --key YOUR_LOADTEST_KEY

Then open the admin page: "Remove simulated" clears the test messages.

## Other notes
- Streamlit removes inline SVG pictures, so the QR code and backdrops are sent as embedded images. The QR library (segno)
  is bundled in `vendor`; commit that folder.
- Everything is stored in `testimonies.db` (SQLite) on the volume. Deleting asks for the delete password and saves a backup first.
