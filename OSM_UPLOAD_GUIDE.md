# מדריך הרצה ובדיקה ב-OSM Sandbox (`osm_uploader.py`)

הסקריפט [`osm_uploader.py`](osm_uploader.py) מיועד להוספת תגיות מזהה רחוב של הלמ"ס (ברירת מחדל: `ref:IL:cbs`, בפורמט `city_code:official_code` מתוך `dist/osm_lamas_streets.csv`) אל מקטעי `way` ב-OpenStreetMap.

**כברירת מחדל הסקריפט עובד אך ורק מול שרת ה-Sandbox** (`https://master.apis.dev.openstreetmap.org`). כתיבה ל-OSM האמיתי (`--live`) חסומה אלא אם מעבירים במפורש גם `--live` וגם `--i-have-community-approval`.

---

## 1. הקמת חשבון ואפליקציית OAuth 2.0 ב-Sandbox

בסיס הנתונים של ה-Sandbox נפרד לגמרי מ-OSM הרגיל — יש לפתוח בו חשבון נפרד:

1. נרשמים ומתחברים לשרת ה-Sandbox:  
   `https://master.apis.dev.openstreetmap.org`
2. עוברים להגדרות המשתמש ← **OAuth 2 applications** ← **Register new application**  
   (בכתובת `https://master.apis.dev.openstreetmap.org/oauth2/applications/new`).
3. ממלאים כך:
   - **Name:** `streets_name_id sandbox uploader`
   - **Redirect URIs:** `urn:ietf:wg:oauth:2.0:oob`  
     *(אם מעדיפים פתיחה אוטומטית בדפדפן עם `--redirect-mode localhost`, מוסיפים במקום/בנוסף: `http://127.0.0.1:8765/callback`)*
   - **Confidential application:** **לא מסומן** (הסקריפט משתמש ב-PKCE, ללא צורך ב-client secret).
   - **Permissions (Scopes):**
     - `Modify the map` (`write_api`)
     - `Read user preferences` (`read_prefs`)
4. שומרים את ה-**Client ID** שמופיע לאחר יצירת האפליקציה.

---

## 2. בדיקה מלאה מקצה לקצה ב-Sandbox (צעד אחר צעד)

### שלב א׳: התחברות OAuth 2.0 ושמירת טוקן ל-Sandbox
מריצים (מחליפים `<CLIENT_ID>` ב-ID שהתקבל):

```bash
.venv/bin/python osm_uploader.py auth --sandbox --client-id "<CLIENT_ID>"
```

הסקריפט ידפיס כתובת URL. פותחים אותה בדפדפן, מאשרים גישה, ומעתיקים את קוד האישור בחזרה לטרמינל.  
הטוקן נשמר מקומית בקובץ `.osm_sandbox_token.json` (בהרשאות `600`, ומוחרג מ-Git ב-`.gitignore`).

*(אופציונלי: אם הוגדר `http://127.0.0.1:8765/callback`, אפשר להוסיף `--redirect-mode localhost` כדי שהאישור יחזור אוטומטית).*

### שלב ב׳: שכפול מדגם רחובות אמיתי לתוך ה-Sandbox (`seed-sandbox`)
מכיוון שה-Sandbox אינו מכיל את מזהי ה-`way` של ישראל מ-OSM הרגיל, פקודת `seed-sandbox` שואבת דוגמה של מקטעים קיימים מ-OSM האמיתי (קריאה בלבד) עבור יישוב קטן (למשל `בית ינאי`), יוצרת עותק נקי שלהם ב-Sandbox (ללא תגית `ref:IL:cbs`), ושומרת מפת תרגום מזהים (`id_map`) תחת `sandbox_runs/`:

```bash
.venv/bin/python osm_uploader.py seed-sandbox --settlement "בית ינאי" --limit 15
```

הפלט ידפיס את קישור ה-Changeset של הזריעה ואת הנתיב המדויק של קובץ ה-`seed_<timestamp>.json`, יחד עם הפקודות הבאות להעתקה והדבקה.

### שלב ג׳: הרצת ניסיון לקריאה בלבד (`--dry-run`) מול ה-Sandbox
מחליפים `<SEED_JSON>` בקובץ שנוצר בשלב ב׳ (למשל `sandbox_runs/seed_20261208_093000.json`):

```bash
.venv/bin/python osm_uploader.py upload \
  --sandbox \
  --settlement "בית ינאי" \
  --id-map "<SEED_JSON>" \
  --dry-run
```

מוודאים שכל המקטעים מקבלים סטטוס `MODIFY` ושדוח ה-JSON נוצר ב-`sandbox_runs/`.

### שלב ד׳: העלאה אמיתית ל-Sandbox וקבלת קישור Changeset לפורום
מריצים את אותה פקודה בלי `--dry-run`:

```bash
.venv/bin/python osm_uploader.py upload \
  --sandbox \
  --settlement "בית ינאי" \
  --id-map "<SEED_JSON>"
```

הסקריפט יפתח Changeset ב-Sandbox, יעלה את התגיות דרך `osmChange 0.6`, יסגור את ה-Changeset אוטומטית, וידפיס:
- קישור לחיץ ל-Changeset ב-Sandbox:  
  `https://master.apis.dev.openstreetmap.org/changeset/<CHANGESET_ID>`  
  *(את הקישור הזה אפשר לצרף ישירות להודעה בפורום הקהילה כהוכחה עובדת!)*
- את הנתיב לדוח ההעלאה: `sandbox_runs/upload_report_sandbox_<timestamp>.json`.

### שלב ה׳: בדיקת Idempotency (הרצה חוזרת ללא עריכות כפולות)
מריצים שוב את שלב ד׳ בדיוק באותה צורה:

```bash
.venv/bin/python osm_uploader.py upload \
  --sandbox \
  --settlement "בית ינאי" \
  --id-map "<SEED_JSON>"
```

התוצאה הצפויה: כל המקטעים מקבלים `SKIP_ALREADY_TAGGED`, ואף Changeset חדש לא נפתח.

### שלב ו׳: בדיקת שחזור (`revert`) במקרה תקלה
כדי להוכיח לקהילה ולעצמנו שיש תוכנית שחזור נקייה שעובדת מקצה לקצה:

```bash
.venv/bin/python osm_uploader.py revert \
  --sandbox \
  --report "<UPLOAD_REPORT_JSON>"
```

הסקריפט בודק שכל מקטע עדיין מחזיק את הערך שהעלינו (אם ממפה אנושי שינה את התגית בינתיים, המקטע ידולג עם `SKIP_MODIFIED_BY_MAPPER`), מסיר את התגית או משחזר את הערך הקודם, ופותח Changeset שחזור ב-Sandbox.

---

## 3. בדיקת Dry-Run מול OSM האמיתי (קריאה בלבד, ללא טוקן וללא עריכה)

אפשר לבדוק בכל עת כמה רחובות אמיתיים ביישוב מסוים מתאימים לעריכה או מדולגים ב-OSM הפעיל — בלי לבצע שום כתיבה ובלי צורך בטוקן:

```bash
.venv/bin/python osm_uploader.py upload --live --dry-run --settlement "בית ינאי"
```

---

## 4. מנגנוני הבטיחות המובנים בקוד

- **חסימת התנגשויות בין יישובים (`SKIP_CONFLICTING_CSV_KEYS`):** הסקריפט סורק את *כל* הקובץ `dist/osm_lamas_streets.csv` לפני הפעלת פילטרים (`--settlement` / `--limit`). אם אותו `osm_id` משודך לשני מזהי למ"ס שונים (כגון רחוב גבול בין שני יישובים), הוא נחסם אוטומטית ולא יועלה.
- **דילוג על מזהים שאינם `way` (`SKIP_NON_WAY_ID`):** שורות מסוג `osmnx_edge` או שאינן `w<digits>` מדולגות אוטומטית.
- **אימות חי לפני כתיבה:** משיכת ה-XML העדכני מה-API לוודא שגרסת ה-`way` עדכנית, שכל צמתי ה-`<nd>` נשמרים בדיוק, שמדובר ב-`highway=*`, וששם הרחוב החי (`name:he` / `name`) עדיין תואם לשם שאיתו חושב השידוך (`SKIP_NAME_MISMATCH` אם הרחוב שונה או פוצל למקרה אחר).
- **חלוקת Changesets לפי יישוב:** כדי להימנע מ-bounding box ענק ומסורבל לבדיקה, כל יישוב מועלה ב-Changeset נפרד (מוגבל ל-`--max-elements`, ברירת מחדל `1000`).
- **מנגנון Fallback והגנת שגיאות אימות:** ניסיון העלאה מרוכזת ב-`osmChange 0.6`; בשגיאת ורסיה/קונפליקט מקומית (`409`) מתבצע ניסיון פרטני לכל `way`, בעוד שגיאות `401`/`403`/`429` עוצרות מיד וסוגרות את ה-Changeset בבלוק `finally`.
- **נעילה כפולה לכתיבה ל-Production:** הרצה אמיתית מול `--live` ללא `--dry-run` נכשלת מיד אלא אם מוסיפים `--i-have-community-approval`.

---

## 5. הרצת הפיילוט החי — 10 יישובים ראשונים (`curled-thaw-unbend`)

לאחר פתיחת חשבון הבוט `curled-thaw-unbend` ב־OSM האמיתי ואישור הדיון בפורום, מריצים את הפיילוט על רשימת 10 היישובים המאומתת ב-[`config/pilot_10_settlements.txt`](config/pilot_10_settlements.txt):

1. **רישום אפליקציית OAuth 2.0 בחשבון `curled-thaw-unbend`:**
   מתחברים לחשבון הבוט ב־`https://www.openstreetmap.org` ← `https://www.openstreetmap.org/oauth2/applications/new`:
   - **Name:** `streets_name_id bot uploader`
   - **Redirect URIs:** `urn:ietf:wg:oauth:2.0:oob`
   - **Confidential application:** לא מסומן (PKCE)
   - **Permissions:** `Modify the map` (`write_api`) ו־`Read user preferences` (`read_prefs`)
2. **התחברות ושמירת טוקן ל־Live (`.osm_live_token.json`):**
   ```bash
   .venv/bin/python osm_uploader.py auth --live --client-id "<LIVE_CLIENT_ID>"
   ```
3. **בדיקת Dry-Run לקריאה בלבד על כל 10 יישובי הפיילוט:**
   ```bash
   .venv/bin/python osm_uploader.py upload --live --dry-run --settlements-file config/pilot_10_settlements.txt
   ```
4. **העלאת הפיילוט החי (Changeset נפרד לכל יישוב, כולל קישורי Wiki והדיון):**
   ```bash
   .venv/bin/python osm_uploader.py upload --live --i-have-community-approval --settlements-file config/pilot_10_settlements.txt
   ```
   *(בדקו שהפלט מציג את המשתמש `curled-thaw-unbend` ודוחות נשמרים תחת `upload_reports/`.)*
5. **ביקורת ושיתוף בפורום:**
   בסיום ההרצה יודפסו קישורי OSM, OSMCha ו־Achavi לכל אחד מ־10 ה־Changesets — מדביקים אותם לביקורת בשרשור `#151183`.  
   אם נדרש שחזור מלא או חלקי של הריצה:
   ```bash
   .venv/bin/python osm_uploader.py revert --live --i-have-community-approval --report "<UPLOAD_REPORT_JSON>"
   ```

