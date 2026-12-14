# Testimony Wall (Streamlit)

    pip install -r requirements.txt
    PUBLIC_URL=https://your-address.example OPERATOR_PIN=1234 streamlit run app.py

**Set PUBLIC_URL.** The QR code points to `PUBLIC_URL/?view=submit`. If it is not set, the QR code points to localhost and will
not work on phones (the Screen tab in the admin page warns you).

Pages (chosen with `?view=`):

- `/?view=submit`    phones. Tabs: "Share a testimony" and "Cheer" (reactions). The QR code opens this.
- `/?view=screen`    the projected screen: testimony and name, header, logo, QR code, ranking meter, floating reactions. Press F11.
- `/?view=operator`  the admin console (Queue, Screen, Categories, Data).

Any page also accepts `&theme=dark` or `&theme=light`. The Auto / Light / Dark switch is in the top-right corner of the phone and admin pages.

Queue tab: pause, next, show how-to guide, approve waiting, **Simulate 100 messages** (varied sample testimonies, flagged as
simulated) and **Remove simulated (N)** (clears only those, no password needed), speed settings, reactions on/off, and the line itself.

Screen tab: header text, screen look (dark/light), logo, QR, ranking meter, thank-you slide, how-to guide options.
Categories tab: add, rename, recolour, hide, reorder and delete categories.
Data tab: CSV download and password-protected delete (a backup copy is saved first in `backups/`).

Notes
- Streamlit removes inline SVG pictures, so the QR code and the backdrop art are sent as embedded images. The QR library
  (segno) is bundled in the `vendor` folder, so it works even if requirements are not installed. Commit the `vendor` folder.
- Everything is stored in `testimonies.db` (SQLite). On Railway, put it on a volume (TESTIMONY_DB=/data/testimonies.db).
- Run ONE copy of the app and open ONE screen page at a time.
