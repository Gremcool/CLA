# Testimony Wall (Streamlit)

    pip install -r requirements.txt
    PUBLIC_URL=https://your-address.example OPERATOR_PIN=1234 streamlit run app.py

Pages (chosen with `?view=`):

- `/?view=submit`    phones. Two tabs: "Share a testimony" and "Cheer" (reactions). The QR code opens this.
- `/?view=screen`    the projected screen: testimony and name, header, logo, QR code, ranking meter, floating reactions. Press F11.
- `/?view=operator`  the admin console, with three tabs:
  - Queue: pause, next, show/hide the how-to guide, reactions on/off, speed settings, review and reorder.
  - Screen: header text, screen look (dark/light), logo, QR, ranking meter, thank-you slide, guide options.
  - Categories: add, rename, recolour, hide, reorder and delete the categories people choose from (starts with Healing,
    Provision, Salvation, Breakthrough, Thanksgiving, Protection and Promotion). Hidden categories disappear from phones but
    keep their testimonies; only empty categories can be deleted. The ranking meter shows the top five.
  - Data: download everything as CSV, and delete (needs the delete password).

Reactions (smile, clap, love it, hallelujah, wow)
- Phones send them from the "Cheer" tab; they float up on the projected screen.
- Switch them off any time with the "Reactions" toggle on the Queue tab. Phones stop immediately.
- Protection built in: one tap per 0.6 s per phone, at most 80 stored per second, and the screen draws at most 10 new
  ones every half second, so a crowd cannot overload it.

How-to guide
- "Show how-to guide" on the Queue tab plays an animated guide on the screen (scan, open the link, type, send). The queue waits while it is showing.
- Screen tab: play it whenever the line is empty, or use your own video/GIF link instead.

Appearance
- Phone and admin pages have an Appearance choice (Auto / Light / Dark) at the bottom of the page.
- The projected screen has its own Dark / Light setting on the Screen tab.

Data
- Everything is stored in `testimonies.db` (SQLite), so 100 people can send at once and they are shown in order.
- Deleting asks for the delete password (first time you create one, stored only as a salted hash).
- Every delete first saves a backup copy in the `backups/` folder (change with BACKUP_DIR).
- Five wrong passwords lock the delete button for a minute.

Notes
- Run ONE copy of the app and open ONE screen page at a time.
- Put the app behind HTTPS and set PUBLIC_URL so the QR code points to the right address.
- Edit BLOCKED words, MAX_WORDS and SEND_COOLDOWN at the top of app.py.
