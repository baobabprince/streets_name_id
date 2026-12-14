/* Settlement comparison room: OSM match layer, GovMap reference and the full
   findings table. All data is embedded in the page; no matching or write-back
   occurs here. */
(function () {
  "use strict";
  const $ = (id) => document.getElementById(id);
  window.addEventListener("error", (event) => {
    if (!event.error || !$("app-status")) return;
    $("app-status").dataset.state = "error";
    $("app-status").textContent = "אירעה שגיאה בכלי הטבלה — הפעולה לא הושלמה.";
    $("fatal").hidden = false;
    $("fatal").textContent =
      "פעולה בטבלה נכשלה. רענון העמוד אמור לטעון מחדש את כל הנתונים.";
  });
  const number = (n) => new Intl.NumberFormat("he-IL").format(n);
  const styles = {
    perfect: ["מאושר · ציון 100", "#218c77"],
    partial: ["מאושר - התאמה חלקית", "#d39a29"],
    "approved-ai": ["AI מאושר", "#407fd0"],
    proposal: ["הצעת AI", "#8f71bf"],
    "geo-review": ["בדיקה גאוגרפית", "#9865b1"],
    unmatched: ["ללא התאמה מאושרת", "#d06451"],
    "non-addressable": ["תשתית ללא כתובת", "#758c6d"],
    "border-spillover": ["גלישת גבול", "#6c8396"],
    unnamed: ["ללא שם", "#87949a"],
    "official-missing": ["ללא התאמה ב־OSM", "#a78351"],
  };
  const state = {
    view: "all",
    query: "",
    page: 0,
    selected: null,
    colors: true,
    scoreMode: "all",
    minScore: null,
    maxScore: null,
    scoreInvalid: false,
    sort: "name-asc",
    pageSize: "all",
  };
  const Scores = window.ComparisonScores;
  const sortLabels = {
    default: "ממצאים תחילה",
    "name-asc": "שם OSM: א–ת",
    "name-desc": "שם OSM: ת–א",
    "official-asc": "שם למ״ס: א–ת",
    "official-desc": "שם למ״ס: ת–א",
    "score-asc": "ציון: מנמוך לגבוה",
    "score-desc": "ציון: מגבוה לנמוך",
    "status-asc": "סטטוס: א–ת",
    "status-desc": "סטטוס: ת–א",
  };
  function pageSize() {
    return state.pageSize === "all"
      ? Math.max(filtered.length, 1)
      : state.pageSize;
  }
  function compareEntries(a, b) {
    const [key, direction] = state.sort.split("-");
    let primary = 0;
    if (key === "score")
      primary = Scores.compareScores(a.score, b.score, direction);
    else {
      const field = (entry) =>
        key === "status"
          ? styles[entry.status][0]
          : key === "official"
            ? entry.official
            : entry.osm || entry.official;
      const x = field(a),
        y = field(b);
      primary = !x
        ? y
          ? 1
          : 0
        : !y
          ? -1
          : x.localeCompare(y, "he") * (direction === "desc" ? -1 : 1);
    }
    return (
      primary ||
      (a.osm || a.official).localeCompare(b.osm || b.official, "he") ||
      a.key.localeCompare(b.key)
    );
  }
  function setSort(order) {
    state.sort = order;
    state.page = 0;
    clearSelection();
    render();
    $("table-scroll").scrollTop = 0;
  }
  let data,
    entries,
    officialEntries,
    layers,
    map,
    cityBounds,
    filtered = [];
  const tabViews = ["all", "unmatched", "official-missing", "ai"];
  let views;

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  }
  function isApproved(r) {
    return (
      Boolean(r[3]) &&
      !["geo-review", "unmatched", "non-addressable", "border-spillover", "unnamed"].includes(r[0])
    );
  }
  function recordStatus(r) {
    return r[0] === "ai" ? (isApproved(r) ? "approved-ai" : "proposal") : r[0];
  }
  function entryMatchInfo(entry) {
    const empty = {
      orig: "",
      norm: "",
      aiMethod: "",
      aiReason: "",
      aiCandName: "",
      rawAiConf: "",
      matchedAlias: "",
      spillover: null,
    };
    const matchInfo = Array.isArray(data.matchInfo) ? data.matchInfo : null;
    if (!matchInfo || !entry || !entry.ids || !entry.ids.length) return empty;
    const hitId =
      entry.ids.find(
        (id) => Array.isArray(matchInfo[id]) && matchInfo[id].length > 0,
      ) ?? entry.ids[0];
    const row = Array.isArray(matchInfo[hitId]) ? matchInfo[hitId] : [];
    return {
      orig: row[0] || "",
      norm: row[1] || "",
      aiMethod: row[2] || "",
      aiReason: row[3] || "",
      aiCandName: row[4] || "",
      rawAiConf: row[5] !== undefined && row[5] !== null ? String(row[5]) : "",
      matchedAlias: row[6] || "",
      spillover: Array.isArray(row[7]) ? row[7] : null,
    };
  }
  const PREFIX_RE =
    /^(רחוב|רח['׳]?|שדרות|שדרת|שד['׳]?|דרך|דר|סמטת|סמטה|סמ['׳]?|כיכר|ככר|כביש|משעול|מבוא|מעלה|מעלות|שביל|טיילת|רחבת|נתיב|מדרגות)\s+/u;
  function extractPrefix(text) {
    const m = String(text || "").trim().match(PREFIX_RE);
    return m ? m[1] : "";
  }
  function stripStreetPrefix(text) {
    let cur = String(text || "").trim();
    let prev = null;
    while (prev !== cur) {
      prev = cur;
      cur = cur.replace(PREFIX_RE, "").trim();
    }
    return cur;
  }
  function compareKey(text) {
    return String(text || "")
      .normalize("NFKC")
      .toLocaleLowerCase("he")
      .replace(/["'׳״\-–—.,()]/g, " ")
      .replace(/\s+/g, " ")
      .trim();
  }
  function normalizeDisplayCompare(text) {
    return String(text || "")
      .normalize("NFKC")
      .replace(/[\u0591-\u05C7]/g, "")
      .replace(/[\u05be\u2010-\u2015-]/g, " ")
      .replace(/["'׳״.,()]/g, "")
      .replace(/(?:^|\s)רח(?=\s|$)/g, " רחוב")
      .replace(/(?:^|\s)שד(?=\s|$)/g, " שדרות")
      .replace(/(?:^|\s)סמ(?=\s)/g, " סמטת ")
      .replace(/(?:^|\s)ככר(?=\s|$)/g, " כיכר")
      .replace(/(?:^|\s)פרופ(?=\s|$)/g, " פרופסור")
      .replace(/\s+/g, " ")
      .toLocaleLowerCase("he")
      .trim();
  }
  function stripArabicArticleKey(text) {
    return normalizeDisplayCompare(text)
      .replace(/^(?:אל|א)\s+/u, "")
      .replace(/^אל(?=[\u0590-\u05FF]{3,})/u, "")
      .replace(/^ה(?=[\u0590-\u05FF]{2,})/u, "")
      .replace(/יי/g, "י")
      .replace(/וו/g, "ו")
      .trim();
  }
  function ktivFold(text) {
    return normalizeDisplayCompare(text)
      .replace(/יי/g, "י")
      .replace(/וו/g, "ו")
      .replace(/(?<=[\u0590-\u05FF])[יו](?=[\u0590-\u05FF])/g, "");
  }
  function sameWordBag(a, b) {
    const wa = stripStreetPrefix(normalizeDisplayCompare(a))
      .split(" ")
      .filter(Boolean)
      .sort()
      .join(" ");
    const wb = stripStreetPrefix(normalizeDisplayCompare(b))
      .split(" ")
      .filter(Boolean)
      .sort()
      .join(" ");
    return Boolean(wa && wb && wa === wb);
  }
  function formatAiEngine(aiMethod) {
    if (aiMethod === "or") return "OpenRouter (pplx-decider)";
    if (aiMethod === "laya") return "מודל מקומי (Local Laya)";
    return "מודל AI";
  }
  function explainFilterReason(rawTag) {
    const tag = String(rawTag || "").trim();
    const paren = tag.match(/^([^(]+)\(([^)]+)\)/);
    const key = (paren ? paren[1] : tag).trim();
    const detail = paren ? paren[2].trim() : "";
    const map = {
      no_match:
        "המודל בחן את רשימת רחובות למ״ס וקבע שאין לרחוב זה התאמה אמיתית ברשימה הרשמית.",
      outside_city:
        "המודל זיהה שהרחוב שייך ליישוב סמוך או אינו רחוב רשמי בעיר זו.",
      feature_type_mismatch:
        "נחסם בשער סוג הישות — המערכת מונעת מיפוי של כיכר, גשר, פארק, טיילת או מחלף לרחוב רגיל ללא ייצוג תואם בלמ״ס.",
      digit_mismatch:
        "נחסם בשער המספרים — הספרות בשם OSM אינן תואמות לספרות שבמועמד למ״ס (למשל מספרי רחוב או גדודים שונים).",
      given_name_only_match:
        "נחסם בשער שמות פרטיים — המערכת מונעת קישור כאשר שם מלא של אישיות קוצר לשם פרטי בלבד ללא שם המשפחה.",
      geographic_distance: detail
        ? `נחסם בשער הקרבה הגאוגרפית — הרחוב מרוחק מעוגן ההתאמה הוודאית של אותו קוד למ״ס בעיר (${detail}), ולכן ככל הנראה מדובר ברחוב אחר.`
        : "נחסם בשער הקרבה הגאוגרפית — הרחוב מרוחק מדי מעוגן ההתאמה הוודאית של אותו קוד למ״ס בעיר.",
      settlement_name_street:
        "נחסם בשער שם היישוב — המערכת מונעת קישור לרשומת שם היישוב הכללית במקום לרחוב אמיתי.",
      no_fuzzy_candidate:
        "לא נמצאה התאמה בסיסית — שלב הסינון המקדים לא הפיק מועמד ראוי לבחינה.",
      low_confidence: detail
        ? `נחסם בשער הביטחון — ביטחון המודל (${detail}) נמוך מסף האישור הנדרש (ובהיעדר אישוש לקסיקלי חוצה־כתב).`
        : "נחסם בשער הביטחון — ביטחון המודל נמוך מסף האישור הנדרש.",
      override_low_confidence: detail
        ? `נחסם בשער הביטחון החריג — בחירת מועמד השונה מהמועמד האוטומטי דורשת ביטחון גבוה יותר (${detail}) או אישוש לקסיקלי מלא.`
        : "נחסם בשער הביטחון החריג — בחירת מועמד שונה מהמועמד האוטומטי לא עברה את סף הביטחון.",
      low_core_wratio: detail
        ? `נחסם בשער דמיון ליבת השם — הדמיון הלשוני של ליבת השם (${detail}) נמוך מהסף המינימלי.`
        : "נחסם בשער דמיון ליבת השם — הדמיון הלשוני למועמד נמוך מהסף המינימלי.",
      override_low_core_wratio: detail
        ? `נחסם בשער דמיון השם לחריגה — הדמיון למועמד שהציע ה־AI (${detail}) נמוך מהסף למניעת התאמות שגויות.`
        : "נחסם בשער דמיון השם לחריגה — הדמיון למועמד שהציע ה־AI נמוך מהסף המינימלי.",
      magnet_raw_hits:
        "נחסם בהגנת מגנט — יותר מדי רחובות שונים הופנו לאותו קוד למ״ס ולכן ההצעה נפסלה.",
      magnet_post_hits:
        "נחסם בהגנת מגנט — מספר חריג של רחובות אושר או הופנה לאותו קוד למ״ס.",
      override_differs:
        "הצעת ה־AI סתרה מועמד פאזי קיים בעל ביטחון גבוה ולכן לא אושרה.",
    };
    if (map[key]) return map[key];
    return `נחסם בשער אימות (${tag}) כדי למנוע התאמה שגויה.`;
  }
  function buildMatchProcedure(entry) {
    const info = entryMatchInfo(entry);
    const r = entry.raw;
    const hasVal = (v) => v !== null && v !== undefined && v !== "";
    const scoreTxt =
      entry.score === null ? "לא זמין" : number(entry.score);
    const aiConfStr = r && hasVal(r[6]) ? String(r[6]) : info.rawAiConf;
    const aiConfNum =
      aiConfStr && !Number.isNaN(Number(aiConfStr)) ? Number(aiConfStr) : null;
    const confTxt = aiConfStr || "לא דווח";
    const engineLabel = formatAiEngine(info.aiMethod);
    const steps = [];

    if (entry.status === "official-missing") {
      steps.push({
        state: "ok",
        title: "מקור ברשימת למ״ס",
        detail: `השם ״${entry.official}״ (קוד ${entry.code}) מופיע בקובץ השמות הרשמי של הלמ״ס עבור ${data.meta.place}.`,
      });
      steps.push({
        state: "warn",
        title: "איתור ברחובות OSM",
        detail:
          "לא קושר לשום מקטע OSM בריצה הקיימת (ייתכן שהרחוב חסר ב־OSM, מסומן ללא שם או תחת כתיב שונה). אפשר לבדוק ב־GovMap.",
      });
      return {
        summary: reason(entry, false),
        steps,
        gateText: "ללא מקטע מקושר ב־OSM",
        engineLabel: "רשימת למ״ס",
      };
    }

    if (entry.status === "unnamed") {
      steps.push({
        state: "warn",
        title: "קליטת מקטע מ־OSM",
        detail: `נקלטו ${number(entry.ids.length)} מקטעי דרך ללא תגית name או name:he.`,
      });
      steps.push({
        state: "fail",
        title: "עצירת התהליך",
        detail:
          "ללא שם טקסטואלי ב־OSM לא ניתן לבצע נרמול, השוואת שמות או התאמת AI מול למ״ס.",
      });
      return {
        summary: reason(entry, false),
        steps,
        gateText: "ללא שם ב־OSM",
        engineLabel: "לא הופעל",
      };
    }

    // Step 1: Input tags & normalization
    let step1Detail = info.orig
      ? `תגית השם הראשית (name) היא ״${info.orig}״ ותגית העברית (name:he) היא ״${entry.osm}״.`
      : `נקרא השם ״${entry.osm}״ מתגיות OSM (name / name:he).`;
    if (info.norm && compareKey(info.norm) !== compareKey(entry.osm)) {
      step1Detail += ` לאחר נרמול (הסרת ניקוד, פיסוק והרחבת קיצורים): ״${info.norm}״.`;
    }
    if (entry.ids.length > 1) {
      step1Detail += ` (מקובץ מ־${number(entry.ids.length)} מקטעי OSM).`;
    }
    steps.push({
      state: "info",
      title: "קליטה ונרמול שם OSM",
      detail: step1Detail,
    });

    // Step 2: Automated name matching (Fuzzy / LAMAS alias / multi-tag / cross-script)
    const targetName = info.matchedAlias || entry.official;
    const viaAlias = Boolean(
      info.matchedAlias && info.matchedAlias !== entry.official,
    );
    const aliasPrefix = viaAlias
      ? `לצד השם הראשי ״${entry.official}״, קוד למ״ס ${entry.code} כולל ברשימה הרשמית גם את האיות הנרדף ״${info.matchedAlias}״. `
      : "";
    const crossScript = /[A-Za-z\u0600-\u06FF]/.test(entry.osm);
    const origHasArabic = Boolean(info.orig && /[\u0600-\u06FF]/.test(info.orig));
    const osmNormCmp = normalizeDisplayCompare(entry.osm);
    const tgtNormCmp = normalizeDisplayCompare(targetName);
    const osmCoreCmp = normalizeDisplayCompare(stripStreetPrefix(entry.osm));
    const tgtCoreCmp = normalizeDisplayCompare(stripStreetPrefix(targetName));
    const origRescued =
      Boolean(info.orig) &&
      Boolean(targetName) &&
      ((normalizeDisplayCompare(stripStreetPrefix(info.orig)) === tgtCoreCmp ||
        sameWordBag(info.orig, targetName)) &&
        osmCoreCmp !== tgtCoreCmp &&
        !sameWordBag(entry.osm, targetName));

    let fuzzySummary = "";
    if (entry.status === "perfect" || entry.status === "partial") {
      if (origRescued) {
        fuzzySummary = `${viaAlias ? `הותאם לאיות הנרדף ״${targetName}״ (קוד ${entry.code}) ` : `אושר אוטומטית (ציון ${scoreTxt}) `}בזכות תגית name המקורית (״${info.orig}״).`;
        steps.push({
          state: "ok",
          title: `התאמה אוטומטית דרך תגית name המקורית (${scoreTxt})`,
          detail: `${aliasPrefix}תגית העברית (״${entry.osm}״) לא הגיעה לוודאות, אך הבדיקה החוזרת מול תגית name המקורית (״${info.orig}״) תאמה במלואה ל״${targetName}״ ולכן ההתאמה אושרה אוטומטית.`,
        });
      } else if (crossScript) {
        fuzzySummary = `אושר אוטומטית (ציון ${scoreTxt}) באמצעות התאמה חוצת־כתב (תעתיק פונטי/שלד עיצורים) ל״${targetName}״.`;
        steps.push({
          state: "ok",
          title: `התאמה חוצת־כתב אוטומטית (${scoreTxt})`,
          detail: `${aliasPrefix}המערכת המירה את השם בכתב לועזי/ערבי (״${entry.osm}״) לצלילים ושלד עיצורים והתאימה ל״${targetName}״ מעל סף האישור האוטומטי (90).`,
        });
      } else if (entry.score === 100) {
        let howDetail = `${aliasPrefix}השוואת השמות העניקה ציון 100 מול ״${targetName}״ ואושרה אוטומטית ללא צורך ב־AI.`;
        let stepTitle = viaAlias
          ? "התאמה אוטומטית לשם נרדף רשמי בלמ״ס (100)"
          : "התאמה אוטומטית מלאה (100)";
        if (String(entry.osm).trim() === String(targetName).trim()) {
          if (viaAlias) {
            stepTitle = "התאמה מדויקת לשם נרדף רשמי בלמ״ס (100)";
            fuzzySummary = `השם ״${entry.osm}״ זהה לאיות הרשמי הנוסף ״${targetName}״ בקוד למ״ס ${entry.code} (״${entry.official}״).`;
            howDetail = `${aliasPrefix}שם ה־OSM (״${entry.osm}״) תאם ישירות לאיות הרשמי הזה בציון 100 — ללא צורך ב־AI.`;
          } else {
            fuzzySummary = `התאמה אוטומטית מדויקת (ציון 100) מול השם הרשמי ״${entry.official}״.`;
            howDetail = `השם ב־OSM זהה ישירות לשם הרשמי בלמ״ס ״${entry.official}״ — אושר אוטומטית בשלב הראשון.`;
          }
        } else if (osmNormCmp && osmNormCmp === tgtNormCmp) {
          stepTitle = viaAlias
            ? "התאמה לשם נרדף רשמי לאחר נרמול (100)"
            : "התאמה אוטומטית לאחר נרמול כתיב וקיצורים (100)";
          fuzzySummary = `הותאם ל״${targetName}״ (ציון 100) לאחר נרמול גרשיים, פיסוק או קיצורים${viaAlias ? ` (שם נרדף של ״${entry.official}״)` : ""}.`;
          howDetail = `${aliasPrefix}לאחר הסרת פיסוק/גרשיים והרחבת קיצורים (״${osmNormCmp}״), השם זהה ישירות ל״${targetName}״ בציון 100.`;
        } else if (osmCoreCmp && osmCoreCmp === tgtCoreCmp) {
          const pOsm = extractPrefix(entry.osm);
          const pTgt = extractPrefix(targetName);
          const strippedList = [pOsm, pTgt]
            .filter(Boolean)
            .map((p) => `״${p}״`)
            .join(" / ");
          stepTitle = viaAlias
            ? "התאמת ליבת השם לשם נרדף בלמ״ס (100)"
            : "התאמה אוטומטית של ליבת השם (100)";
          fuzzySummary = `אושר אוטומטית (ציון 100) לאחר הסרת קידומת סוג הדרך (ליבה זהה: ״${stripStreetPrefix(entry.osm)}״).`;
          howDetail = `${aliasPrefix}לאחר הסרת קידומת סוג הדרך (${strippedList || "סוג דרך"}) מהשוואת הליבה, השם ״${stripStreetPrefix(entry.osm)}״ זהה ל״${stripStreetPrefix(targetName)}״ בציון 100.`;
        } else if (sameWordBag(entry.osm, targetName)) {
          stepTitle = viaAlias
            ? "התאמה בהיפוך מילים לשם נרדף בלמ״ס (100)"
            : "התאמה אוטומטית בהיפוך סדר מילים (100)";
          fuzzySummary = `אושר אוטומטית (ציון 100) — אותן מילים מופיעות ב־OSM וב״${targetName}״ בסדר שונה.`;
          howDetail = `${aliasPrefix}אותן מילים מופיעות ב־OSM (״${entry.osm}״) וברישום למ״ס (״${targetName}״) בסדר הפוך ואושרו אוטומטית בציון 100.`;
        } else if (
          stripArabicArticleKey(stripStreetPrefix(entry.osm)) ===
          stripArabicArticleKey(stripStreetPrefix(targetName))
        ) {
          stepTitle = "התאמת יידוע ותעתיק ערבי־עברי (100)";
          fuzzySummary = `אושר אוטומטית (ציון 100) באמצעות האחדת יידוע (ה־/אל־) ותעתיק בין ״${entry.osm}״ ל״${targetName}״.`;
          howDetail = `${aliasPrefix}איחוד תווית היידוע הערבית/עברית (ה־ ↔ אל־ / א־), גרש ואמות קריאה השווה בין ״${entry.osm}״ ל״${targetName}״${origHasArabic ? ` (נתמך גם בתגית הערבית ״${info.orig}״)` : ""} בציון 100.`;
        } else if (origHasArabic) {
          stepTitle = "התאמה אוטומטית דרך תגית הערבית (100)";
          fuzzySummary = `אושר אוטומטית (ציון 100) מתעתיק תגית הערבית (״${info.orig}״) ל״${targetName}״.`;
          howDetail = `${aliasPrefix}תגית השם הראשית בערבית (״${info.orig}״) תועתקה לצלילי עיצורים ותאמה לשם ״${targetName}״ בציון 100.`;
        } else {
          fuzzySummary = `התאמה אוטומטית מאושרת (ציון 100) לשם ״${entry.official}״${viaAlias ? ` (דרך השם הנרדף ״${targetName}״)` : ""}.`;
        }
        steps.push({ state: "ok", title: stepTitle, detail: howDetail });
      } else {
        const isKtivDiff =
          ktivFold(osmCoreCmp) &&
          ktivFold(osmCoreCmp) === ktivFold(tgtCoreCmp);
        fuzzySummary = isKtivDiff
          ? `אושר אוטומטית בהתאמה חלקית (${scoreTxt} ≥ 90) מול ״${targetName}״ — הבדל כתיב מלא/חסר.`
          : `אושר אוטומטית בהתאמה חלקית (ציון ${scoreTxt} ≥ 90) לשם ״${targetName}״${viaAlias ? ` (שם נרדף של ״${entry.official}״)` : ""}.`;
        steps.push({
          state: "ok",
          title: isKtivDiff
            ? `התאמה חלקית: כתיב מלא/חסר (${scoreTxt} ≥ 90)`
            : `התאמה אוטומטית חלקית (${scoreTxt} ≥ 90)`,
          detail: isKtivDiff
            ? `${aliasPrefix}נמצא דמיון גבוה מול ״${targetName}״ עם הבדל כתיב מלא/חסר (אמות קריאה י/ו) — עבר את סף האישור האוטומטי (90) ללא AI.`
            : `${aliasPrefix}נמצא דמיון גבוה לשם ״${targetName}״ (מעל סף האישור האוטומטי 90), בעקבות הבדל איות קל, שם אמצעי או קידומת — אושר ללא AI.`,
        });
      }
      return {
        summary: fuzzySummary,
        steps,
        gateText: viaAlias
          ? "אושר אוטומטית (איות נרדף בלמ״ס)"
          : "עבר אישור אוטומטי (סף ≥ 90)",
        engineLabel: origRescued
          ? "התאמה אוטומטית (תגית name)"
          : crossScript || origHasArabic
            ? "התאמה חוצת־כתב"
            : viaAlias
              ? "השוואת שמות (איות נרדף בלמ״ס)"
              : "השוואת שמות אוטומטית",
      };
    }

    // Deferred to AI: either score < 90 or an ambiguous multi-ID core tie at >= 90
    const fuzzyCandidateText = entry.official
      ? ` מול המועמד ״${entry.official}״`
      : "";
    const isCoreTie = entry.score !== null && entry.score >= 90;
    steps.push({
      state: isCoreTie ? "warn" : "info",
      title: isCoreTie
        ? `בדיקת שמות אוטומטית (ציון ${scoreTxt} — תיקו דו־משמעי)`
        : entry.score !== null
          ? `בדיקת שמות אוטומטית (ציון ${scoreTxt} < 90)`
          : "בדיקת שמות אוטומטית",
      detail: isCoreTie
        ? `השוואת השמות העניקה ציון ${scoreTxt}${fuzzyCandidateText}, אך לאחר הסרת קידומת סוג הדרך נמצא תיקו דו־משמעי בין כמה קודי למ״ס אפשריים (למשל רחוב מול סמטה/שדרה) — הועבר לבחינת AI להכרעה.`
        : entry.score !== null
          ? `השוואת השמות העניקה ציון ${scoreTxt}${fuzzyCandidateText} — מתחת לסף האישור האוטומטי (90), ולכן הרחוב הועבר לבחינת AI.`
          : "לא נמצא מועמד אוטומטי שעובר את סף הביטחון (90), ולכן הרחוב הועבר לבחינת המשך.",
    });

    // Step 3: AI assessment (if invoked)
    const aiUsed = Boolean(
      info.aiMethod ||
        info.aiReason ||
        aiConfStr ||
        info.aiCandName ||
        (r && hasVal(r[5])) ||
        ["approved-ai", "proposal"].includes(entry.status),
    );
    const candLabel =
      info.aiCandName ||
      entry.official ||
      (r && hasVal(r[5]) ? `קוד ${r[5]}` : "");
    if (aiUsed) {
      if (info.aiReason === "no_match") {
        steps.push({
          state: "fail",
          title: `בחינת AI · ${engineLabel}`,
          detail: `המודל בחן את מועמדי למ״ס וקבע שאין לרחוב התאמה אמיתית (ביטחון מדווח: ${confTxt}).`,
        });
      } else if (info.aiReason === "outside_city") {
        steps.push({
          state: "fail",
          title: `בחינת AI · ${engineLabel}`,
          detail: `המודל זיהה שהרחוב שייך ליישוב אחר ואינו רחוב רשמי ב${data.meta.place} (ביטחון: ${confTxt}).`,
        });
      } else {
        steps.push({
          state: entry.status === "unmatched" ? "warn" : "info",
          title: `בחינת AI · ${engineLabel}`,
          detail: candLabel
            ? `המודל הצביע על המועמד ״${candLabel}״ (ביטחון שדיווח המודל: ${confTxt}).`
            : `המודל בחן את ההתאמה (ביטחון שדיווח המודל: ${confTxt}).`,
        });
      }
    }

    // Step 4: Safety gates & final verdict
    let gateText = "הושלם";
    let finalSummary = reason(entry, false);
    if (entry.status === "approved-ai") {
      let gateDetail =
        "ההצעה עברה את שערי האימות (התאמת ספרות, סוג ישות, מניעת שם פרטי בלבד והגנת מגנט) ואושרה לכיסוי.";
      if (aiConfNum !== null && aiConfNum >= 0.8) {
        gateDetail = `עבר את סף הוודאות של ה־AI (ביטחון ${confTxt} ≥ 0.80) ואת כל שערי האימות (ספרות, סוג ישות, שם מלא והגנת מגנט) ← אושר לכיסוי.`;
        gateText = "אושר (סף AI + שערי אימות)";
      } else if (aiConfNum !== null && aiConfNum >= 0.7) {
        gateDetail = `אושר בשער ההסכמה/כיול לקסיקלי (ביטחון ${confTxt} ≥ 0.70 עם תמיכת התאמת השמות) ועבר את כל שערי הדיוק ← אושר לכיסוי.`;
        gateText = "אושר (כיול הסכמה + שערי אימות)";
      } else if (aiConfNum !== null) {
        gateDetail = `אושר במסלול הכיול הלקסיקלי/חוצה־כתב (ביטחון ${confTxt} אומת מול חפיפת מילות ליבה או תגית רב־שפתית) ועבר את שערי הדיוק ← אושר לכיסוי.`;
        gateText = "אושר (כיול לקסיקלי/חוצה־כתב)";
      } else {
        gateText = "אושר (AI + שערי אימות)";
      }
      steps.push({
        state: "ok",
        title: "אישור סופי בשערי האימות",
        detail: gateDetail,
      });
      finalSummary = `הותאם ע״י ${engineLabel} ל״${entry.official}״ (ביטחון ${confTxt}) ועבר את שערי האימות לכיסוי המאושר.`;
    } else if (entry.status === "proposal") {
      gateText = "ממתין לאישור סופי";
      steps.push({
        state: "warn",
        title: "הכרעה: הצעה בלבד",
        detail:
          "נרשמה הצעת AI ללא מזהה התאמה סופי, ולכן היא מוצגת כהצעה ואינה נספרת בכיסוי המאושר.",
      });
      finalSummary = `הוצע ע״י ${engineLabel} (${candLabel || "קוד מוצע"}), אך טרם אושר סופית.`;
    } else if (entry.status === "geo-review") {
      gateText = "ממתין לבדיקה גאוגרפית";
      steps.push({
        state: "warn",
        title: "הכרעה: דורש בדיקה גאוגרפית",
        detail: `נדרש אימות מיקום גאוגרפי${r && hasVal(r[7]) ? ` (${r[7]})` : ""}${r && hasVal(r[8]) ? ` — מרחק מעוגן התאמה: ${r[8]} מ׳` : ""}.`,
      });
      finalSummary = `הותאם בהסתייגות ודורש בדיקה גאוגרפית לפני אישור סופי.`;
    } else if (entry.status === "border-spillover") {
      const sp = Array.isArray(info.spillover) ? info.spillover : [];
      const spCity = sp[0] || "";
      const spId = sp[1] || "";
      const spName = sp[2] || entry.osm;
      const spPct =
        sp[3] !== undefined && sp[3] !== null && sp[3] !== "" ? sp[3] : "";
      gateText = spCity ? `גלישת גבול מ${spCity}` : "גלישת גבול";
      const pctText =
        spPct !== ""
          ? Number(spPct) > 50
            ? `גבול ה־OSM של ${data.meta.place} כולל ${spPct}% מאורך המקטע, אך המקטע סמוך/מחובר ל${spCity || "יישוב השכן"}`
            : `רק ${spPct}% מאורך המקטע נמצאים בגבולות ${data.meta.place} ורובו עובר ב${spCity || "יישוב השכן"}`
          : `רוב המקטע נמצא ביישוב השכן ${spCity || ""}`;
      const matchText = spCity
        ? `, ושם הרחוב תואם ברשימת למ״ס של ${spCity} ל״${spName}״${spId ? ` (קוד ${spId})` : ""}.`
        : ".";
      steps.push({
        state: "info",
        title: "זיהוי גלישת גבול גאוגרפית",
        detail: `${pctText}${matchText} הרחוב מסווג כגלישת גבול ואינו נספר כפער ב${data.meta.place}.`,
      });
      finalSummary = spCity
        ? Number(spPct) > 50
          ? `גלישת גבול: הרחוב שייך רשמית ל${spCity} (״${spName}״${spId ? `, קוד ${spId}` : ""}) ואינו נספר כפער ב${data.meta.place}.`
          : `גלישת גבול: רוב המקטע שייך רשמית ל${spCity} (״${spName}״${spId ? `, קוד ${spId}` : ""}) ואינו נספר כפער ב${data.meta.place}.`
        : reason(entry, false);
    } else if (entry.status === "non-addressable") {
      gateText = "תשתית ללא כתובת";
      steps.push({
        state: "info",
        title: "הכרעה: תשתית שאינה בר־כתובת",
        detail: `המקטע הוא תשתית או דרך שאינה בר־כתובת (כיכר, דרך/ציר ביטחון, שביל היקפי, דרך צבאית, שביל או דרך שירות), ולכן אינו נספר כחוסר התאמה ב${data.meta.place}.`,
      });
      finalSummary = reason(entry, false);
    } else {
      // unmatched
      if (info.aiReason && info.aiReason.startsWith("filtered:")) {
        const tag = info.aiReason.slice("filtered:".length);
        const explained = explainFilterReason(tag);
        gateText = `נחסם: ${tag}`;
        steps.push({
          state: "fail",
          title: "חסימה בשער האימות",
          detail: explained,
        });
        finalSummary = explained;
      } else if (
        info.aiReason === "no_match" ||
        info.aiReason === "outside_city"
      ) {
        gateText =
          info.aiReason === "outside_city"
            ? "שויך ליישוב אחר"
            : "AI קבע שאין התאמה";
        steps.push({
          state: "fail",
          title: "הכרעה: ללא התאמה מאושרת",
          detail: explainFilterReason(info.aiReason),
        });
        finalSummary = explainFilterReason(info.aiReason);
      } else if (r && hasVal(r[7])) {
        gateText = `גאוגרפיה: ${r[7]}`;
        steps.push({
          state: "fail",
          title: "הכרעה: אימות גאוגרפי נכשל",
          detail: `הבדיקה הגאוגרפית (${r[7]}${hasVal(r[8]) ? `, מרחק ${r[8]} מ׳` : ""}) לא אישרה את הקישור.`,
        });
        finalSummary = `לא אושר בבדיקה הגאוגרפית (${r[7]}).`;
      } else {
        gateText = "לא עבר סף אישור";
        steps.push({
          state: "fail",
          title: "הכרעה: ללא התאמה מאושרת",
          detail:
            "בריצה הקיימת לא התקבלה החלטה שעברה את סף האישור ושערי האימות (אין בכך קביעה שהרחוב חסר במציאות).",
        });
        finalSummary = reason(entry, false);
      }
    }

    return {
      summary: finalSummary,
      steps,
      gateText,
      engineLabel: aiUsed ? engineLabel : "השוואת שמות אוטומטית",
    };
  }
  function reason(entry, short = false) {
    if (entry.status === "approved-ai")
      return short
        ? "השם הרשמי נבחר בעזרת AI."
        : `ה־AI קישר את הרחוב לשם למ״ס ״${entry.official}״ (קוד ${entry.code}). הקישור נכלל בהתאמות המאושרות ובחישוב הכיסוי.`;
    const reasons = {
      perfect: [
        "התאמה מאושרת עם ציון 100.",
        "קיימת התאמה מאושרת עם ציון התאמה 100. הציון עשוי להתבסס על עיבוד ונרמול שמות, ולא בהכרח על כתיב זהה או אימות בשטח.",
      ],
      partial: [
        "התאמה מאושרת עם ציון חלקי.",
        "נמצאה התאמה מאושרת עם ציון נמוך מ־100. הציון מתאר את התאמת השמות באלגוריתם, ולא את הסיכוי שהרחוב נכון.",
      ],
      proposal: [
        "הצעת AI שטרם אושרה.",
        "קיימת הצעת AI ללא מזהה התאמה סופי. זו הצעה בלבד והיא אינה נכללת בכיסוי המאושר.",
      ],
      "geo-review": [
        "ההתאמה דורשת בדיקה גאוגרפית.",
        "הנתונים מסמנים שנדרשת בדיקה גאוגרפית לפני אישור. אין להסיק מכך שהרחוב חסר או שמיקומו שגוי.",
      ],
      unmatched: [
        "לא נמצאה התאמה מאושרת בריצה הקיימת.",
        "לא נמצאה התאמה מאושרת בריצה הקיימת. השם הרשמי המוצג, אם ישנו, הוא מועמד בלבד. הפער עשוי לנבוע מהבדל בשם, משיוך ליישוב או ממגבלת ההתאמה — אין כאן קביעה שהרחוב חסר.",
      ],
      "non-addressable": [
        "תשתית שאינה בר־כתובת.",
        "השם מתאר תשתית — כיכר, דרך/ציר ביטחון, שביל היקפי או דרך צבאית — שלא ניתנת לכתובת. היא לא נספרת כחוסר התאמה ולא נכללת בכיסוי המאושר, אך נשמרת כאן לשקיפות.",
      ],
      "border-spillover": [
        "גלישת גבול מיישוב שכן.",
        "רוב המקטע נמצא מעבר לגבול העירוני ותואם רשמית לרשימת למ״ס של היישוב השכן, ולכן אינו נספר כפער ביישוב זה.",
      ],
      unnamed: [
        "למקטע אין שם בנתוני המקור.",
        "למקטע אין שם בנתוני OSM שנבדקו. הוא אינו מאפשר השוואת שמות רגילה.",
      ],
      "official-missing": [
        "שם רשמי ללא רחוב OSM מזוהה.",
        "השם מופיע ברשימת למ״ס, אך לא קושר לרחוב OSM בריצה הקיימת. אין בנתונים האלה מיקום מזוהה להצגה בצד OSM; אפשר לחפש את השם ב־GovMap. אין להסיק מכך שהרחוב אינו קיים ב־OSM.",
      ],
    };
    return (reasons[entry.status] || reasons.unmatched)[short ? 0 : 1];
  }
  function normalized(text) {
    return String(text)
      .normalize("NFKC")
      .toLocaleLowerCase("he")
      .replace(/["'׳״]/g, "")
      .trim();
  }
  function matches(entry) {
    return (
      !state.query ||
      normalized(
        [entry.osm, entry.official, entry.code, entry.raw && entry.raw[5]].join(
          " ",
        ),
      ).includes(state.query)
    );
  }
  function scoreDisplay(entry) {
    if (entry.score === null) return el("span", "score-missing", "לא זמין");
    const box = el("span", "score-display");
    const value = el("span", "score-value", number(entry.score));
    const meter = el("span", "score-meter");
    meter.setAttribute("aria-hidden", "true");
    const bar = el("i");
    bar.style.width = `${entry.score}%`;
    meter.append(bar);
    box.append(value, meter);
    const grouped = entry.ids.length > 1;
    box.title = grouped
      ? `הציון הנמוך הזמין בין שמות OSM המקושרים: ${entry.score}; טווח ${entry.score}–${entry.scoreMax}. לא אחוז ודאות.`
      : `ציון האלגוריתם: ${entry.score} מתוך 100, לא אחוז ודאות.`;
    if (grouped) box.append(el("span", "score-group-note", "הנמוך בקוד"));
    return box;
  }
  function resetScoreFilter() {
    state.scoreMode = "all";
    state.minScore = null;
    state.maxScore = null;
    state.scoreInvalid = false;
    $("score-mode").value = "all";
    [$("score-min"), $("score-max")].forEach((input) => {
      input.value = "";
      input.disabled = false;
      input.setAttribute("aria-invalid", "false");
    });
    $("score-error").hidden = true;
  }
  function updateScoreFilter(fromRange = true) {
    // Entering either bound explicitly opts into scored-only filtering.
    if (fromRange) $("score-mode").value = "scored";
    state.scoreMode = $("score-mode").value;
    const min = $("score-min"),
      max = $("score-max");
    min.disabled = max.disabled = state.scoreMode === "missing";
    state.minScore = min.value === "" ? null : Number(min.value);
    state.maxScore = max.value === "" ? null : Number(max.value);
    const inverted =
      state.minScore !== null &&
      state.maxScore !== null &&
      state.minScore > state.maxScore;
    state.scoreInvalid = !min.validity.valid || !max.validity.valid || inverted;
    min.setAttribute("aria-invalid", String(!min.validity.valid || inverted));
    max.setAttribute("aria-invalid", String(!max.validity.valid || inverted));
    $("score-error").hidden = !state.scoreInvalid;
    state.page = 0;
    clearSelection();
    render();
  }
  function parseOsmId(rawId) {
    const text = String(rawId || "").trim();
    if (!text) return null;
    const m = /^([wrn])?(\d+)$/i.exec(text);
    if (!m) return null;
    const prefix = (m[1] || "w").toLowerCase();
    const kind =
      prefix === "r" ? "relation" : prefix === "n" ? "node" : "way";
    return { kind, id: m[2], label: `${prefix}${m[2]}` };
  }
  function entryCenter(entry) {
    const pts = [];
    (entry.ids || []).forEach((id) => {
      (data.geometry[id] || []).forEach((line) => {
        line.forEach((pt) => pts.push(pt));
      });
    });
    if (!pts.length) return null;
    let sumLat = 0;
    let sumLon = 0;
    pts.forEach(([lat, lon]) => {
      sumLat += lat;
      sumLon += lon;
    });
    return [sumLat / pts.length, sumLon / pts.length];
  }
  function entryOsmIds(entry) {
    if (!Array.isArray(data.osmIds) || !entry || !entry.ids) return [];
    const seen = new Set();
    const out = [];
    entry.ids.forEach((id) => {
      const list = data.osmIds[id];
      if (!Array.isArray(list)) return;
      list.forEach((raw) => {
        const text = String(raw || "").trim();
        if (text && !seen.has(text)) {
          seen.add(text);
          out.push(text);
        }
      });
    });
    return out;
  }
  // A table row groups names, not individual OSM objects. Preserve the record
  // associated with each object when reporting from a grouped official view.
  function reportSegments(entry) {
    const segments = [];
    const seen = new Set();
    (entry.ids || []).forEach((id) => {
      const record = entries[id];
      const ids = Array.isArray(data.osmIds?.[id]) ? data.osmIds[id] : [];
      const present = ids.map((raw) => String(raw || "").trim()).filter(Boolean);
      if (!present.length) segments.push({ record, rawId: "" });
      present.forEach((rawId) => {
        const parsed = window.SegmentReports.parseId(rawId);
        const key = parsed ? parsed.key : rawId;
        if (!seen.has(key)) {
          seen.add(key);
          segments.push({ record, rawId: key });
        }
      });
    });
    return segments;
  }
  function reportLink(segment, label) {
    const record = segment.record;
    const link = el("a", "segment-report-link", label);
    link.href = window.SegmentReports.issueUrl({
      page: window.location.href,
      place: data.meta.place,
      street: record.osm,
      rawId: segment.rawId,
      official: record.official,
      code: record.code,
      status: styles[record.status][0],
    });
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    link.setAttribute("aria-label", `דיווח על בעיה: ${record.osm}${segment.rawId ? `, מקטע ${segment.rawId}` : ""} (נפתח בחלון חדש)`);
    link.onclick = (event) => event.stopPropagation();
    return link;
  }
  function renderReports(entry, selectedSegment = "") {
    let panel = $("segment-reports");
    if (!panel) {
      panel = el("section", "segment-reports");
      panel.id = "segment-reports";
      $("selection").insertBefore(panel, $("selection").querySelector(".technical-panel"));
    }
    panel.replaceChildren();
    panel.append(el("h3", "", "מצאתם בעיה? דווחו על המקטע"));
    panel.append(el("p", "", "בחרו את מקטע ה־OSM הרלוונטי. ייפתח דיווח עם פרטי היישוב, הרחוב והמקטע; אפשר להוסיף תיאור לפני השליחה. המפה כאן מציגה את הרחוב המקובץ; לפתיחת מקטע מדויק השתמשו בקישור ל־OSM."));
    const list = el("ul", "segment-report-list");
    reportSegments(entry).forEach((segment) => {
      const item = el("li", "segment-report-item");
      if (segment.rawId === selectedSegment && selectedSegment) {
        item.classList.add("segment-report-selected");
        item.id = "reported-segment";
      }
      const title = el("span", "segment-report-name", `${segment.record.osm} · ${segment.rawId || "מקטע לא מזוהה"}`);
      item.append(title);
      const parsed = window.SegmentReports.parseId(segment.rawId);
      if (parsed) {
        const osm = el("a", "segment-osm-link", "הצגת המקטע ב־OSM ↗");
        osm.href = `https://www.openstreetmap.org/${parsed.kind}/${parsed.id}`;
        osm.target = "_blank";
        osm.rel = "noopener noreferrer";
        item.append(osm);
      }
      item.append(reportLink(segment, "דיווח על המקטע ↗"));
      list.append(item);
    });
    panel.append(list);
  }
  function osmEditUrl(rawId, center) {
    const parsed = parseOsmId(rawId);
    const hash = center
      ? `#map=18/${center[0].toFixed(5)}/${center[1].toFixed(5)}`
      : "";
    if (parsed)
      return `https://www.openstreetmap.org/edit?editor=id&${parsed.kind}=${parsed.id}${hash}`;
    if (center) return `https://www.openstreetmap.org/edit?editor=id${hash}`;
    return null;
  }
  function osmEditHrefForEntry(entry) {
    const ids = entryOsmIds(entry);
    const center = entryCenter(entry);
    return osmEditUrl(ids[0] || "", center);
  }
  function badge(entry) {
    const [label, color] = styles[entry.status];
    const node = el("span", "status-tag");
    node.style.setProperty("--status", color);
    node.append(el("span", "dot"), document.createTextNode(label));
    return node;
  }
  function govUrl(name) {
    const params = new URLSearchParams();
    const centre = data.meta.govmap;
    if (centre) params.set("c", `${centre.x},${centre.y}`);
    params.set("z", name || !centre ? "12" : "7");
    if (name || !centre)
      params.set("q", name ? `${name}, ${data.meta.place}` : data.meta.place);
    return `https://www.govmap.gov.il/?${params}`;
  }
  function navigateGov(name = "") {
    const url = govUrl(name);
    $("gov-map").src = url;
    $("gov-external").href = url;
    $("gov-fallback").href = url;
    $("gov-context").textContent = name
      ? `חיפוש: ${name} · התוצאה תלויה ב־GovMap`
      : "תצוגת היישוב · ללא סנכרון עם OSM";
  }
  function aiDescription() {
    const ai = entries.filter((e) =>
      ["approved-ai", "proposal"].includes(e.status),
    );
    const approved = ai.filter((e) => e.status === "approved-ai").length;
    const base =
      "התאמות AI: מאושרות והצעות מסומנות בנפרד לפי קיום מזהה סופי.";
    if (!ai.length) return `${base} ביישוב זה אין התאמות AI.`;
    if (approved === ai.length)
      return `${base} ביישוב זה כל ${number(ai.length)} התאמות ה־AI מאושרות.`;
    return `${base} ביישוב זה ${number(approved)} מתוך ${number(ai.length)} התאמות ה־AI מאושרות.`;
  }
  function setupModels() {
    entries = data.records.map((r, i) => ({
      key: `osm-${i}`,
      osm: r[1] || "ללא שם",
      official: r[2],
      code: r[3],
      status: recordStatus(r),
      ...Scores.summarizeScores([r[4]]),
      raw: r,
      ids: [i],
    }));
    const byOfficial = new Map();
    entries
      .filter((e) => isApproved(e.raw))
      .forEach((e) => {
        if (byOfficial.has(e.code)) {
          const current = byOfficial.get(e.code);
          current.ids.push(...e.ids);
          current.osm += ` / ${e.osm}`;
        } else
          byOfficial.set(e.code, {
            ...e,
            key: `official-${e.code}`,
            ids: [...e.ids],
          });
      });
    // A code can link to several OSM names. Use its lowest available score
    // consistently for display, filtering and sorting, not an arbitrary first row.
    byOfficial.forEach((entry) => {
      Object.assign(
        entry,
        Scores.summarizeScores(entry.ids.map((id) => entries[id].raw[4])),
      );
      const representative = entry.ids
        .map((id) => entries[id])
        .find((item) => item.score === entry.score);
      // Explanation/status must describe the same match as the displayed score.
      entry.raw = representative.raw;
      entry.status = representative.status;
    });
    const missing = data.missingOfficial.map((name, i) => ({
      key: `missing-${i}`,
      osm: "",
      official: name,
      code: "",
      status: "official-missing",
      ...Scores.summarizeScores([]),
      ids: [],
    }));
    officialEntries = [...byOfficial.values(), ...missing];
    const approved = entries.filter((e) => isApproved(e.raw));
    views = {
      all: {
        label: "כל שמות OSM",
        items: entries,
        description:
          "כל שמות OSM שנבדקו — עם ובלי התאמה. אפשר למיין לפי שם, ציון או סטטוס בלחיצה על כותרת העמודה.",
      },
      unmatched: {
        label: "OSM ללא התאמה",
        items: entries.filter((e) => e.status === "unmatched"),
        description:
          "שמות OSM ללא התאמה מאושרת בלמ״ס. מועמד להתאמה אינו שם רשמי מאושר.",
      },
      "official-missing": {
        label: "למ״ס ללא התאמה",
        items: missing,
        description:
          "שמות רשמיים שלא קושרו ל־OSM. מיקומם אינו ידוע בנתונים שנבדקו; ניתן לחפש אותם ב־GovMap.",
      },
      ai: {
        label: "התאמות AI",
        items: entries.filter((e) =>
          ["approved-ai", "proposal"].includes(e.status),
        ),
        description: aiDescription(),
      },
      "geo-review": {
        label: "בדיקה גאוגרפית",
        items: entries.filter((e) => e.status === "geo-review"),
        description:
          "התאמות המסומנות לבדיקה גאוגרפית. אינן נכללות בכיסוי המאושר.",
      },
      approved: {
        label: "OSM עם התאמה מאושרת",
        items: approved,
        description:
          "שמות OSM עם התאמה מאושרת, כולל AI מאושר. כמה שמות עשויים להיות מקושרים לאותו קוד למ״ס.",
      },
      "official-all": {
        label: "כל רחובות למ״ס",
        items: officialEntries,
        description:
          "רשימה לפי קוד רשמי עבור ההתאמות המאושרות, ולפי השמות ברשימת הפערים עבור היתר. כל קוד מאושר מוצג פעם אחת.",
      },
      "official-approved": {
        label: "למ״ס עם התאמה מאושרת",
        items: [...byOfficial.values()],
        description:
          "קודי למ״ס ייחודיים עם התאמה מאושרת ל־OSM. כל קוד מוצג פעם אחת, גם אם קושר למספר שמות OSM.",
      },
    };
    Object.keys(styles).forEach((status) => {
      if (!(status in views) && status !== "official-missing")
        views[status] = {
          label: styles[status][0],
          items: entries.filter((e) => e.status === status),
          description:
            "שמות OSM המסוננים לפי סטטוס ההתאמה שנבחר בהרכב ההתאמות.",
        };
    });
    const rank = {
      unmatched: 0,
      "geo-review": 1,
      proposal: 2,
      "approved-ai": 3,
      partial: 4,
      perfect: 5,
      "border-spillover": 6,
      unnamed: 7,
      "non-addressable": 8,
    };
    Object.values(views).forEach(
      (v) =>
        (v.items = [...v.items].sort(
          (a, b) =>
            (rank[a.status] ?? 0) - (rank[b.status] ?? 0) ||
            (a.osm || a.official).localeCompare(b.osm || b.official, "he"),
        )),
    );
  }
  function setupOverview() {
    const d = data.meta.diagnostics || {};
    const approved = views.approved.items.length;
    const official = data.approvedOfficialCount;
    const totalOsm = d.total_osm_streets ?? entries.length;
    const spillover =
      d.border_spillover_osm_streets ??
      entries.filter((e) => e.status === "border-spillover").length;
    const nonAddressable =
      d.non_addressable_osm_streets ??
      entries.filter((e) => e.status === "non-addressable").length;
    const effectiveOsm = Math.max(
      totalOsm - spillover - nonAddressable,
      approved,
    );
    const totalOfficial = d.total_lamas_streets ?? officialEntries.length;
    const pct = (part, whole) =>
      whole ? ((100 * part) / whole).toFixed(1) : null;
    $("snapshot-osm").textContent = number(views.unmatched.items.length);
    $("snapshot-official").textContent = number(
      views["official-missing"].items.length,
    );
    $("osm-total").textContent = number(totalOsm);
    $("official-total").textContent = number(totalOfficial);
    const osmPct = pct(approved, effectiveOsm);
    const officialPct = pct(official, totalOfficial);
    $("osm-coverage").textContent = osmPct === null ? "—" : `${osmPct}%`;
    $("official-coverage").textContent =
      officialPct === null ? "—" : `${officialPct}%`;
    $("osm-bar").style.width = `${osmPct || 0}%`;
    $("official-bar").style.width = `${officialPct || 0}%`;
    const excluded = [];
    if (spillover > 0) excluded.push(`${number(spillover)} גלישות גבול`);
    if (nonAddressable > 0)
      excluded.push(`${number(nonAddressable)} תשתיות לא־כתובתיות`);
    $("osm-ratio").textContent = excluded.length
      ? `${number(approved)} מתוך ${number(effectiveOsm)} שמות (לא כולל ${excluded.join(" ו־")})`
      : `${number(approved)} מתוך ${number(totalOsm)} שמות · כולל AI מאושר`;
    $("official-ratio").textContent = totalOfficial
      ? `${number(official)} מתוך ${number(totalOfficial)} קודים רשמיים`
      : "אין רחובות ברשימת למ״ס להשוואה";
    if (data.missingOfficialListed < data.missingOfficialTotal)
      $("omb-note").textContent =
        "שמות מהרשימה הרשמית שלא נמצאה להם התאמה ב־OSM. לחיצה על שם מחפשת אותו ב־GovMap. " +
        `מוצגים ${number(data.missingOfficialListed)} מתוך ${number(data.missingOfficialTotal)} שמות; הרצה מחדש תציג את הרשימה המלאה.`;
    const counts = entries.reduce(
      (a, e) => ((a[e.status] = (a[e.status] || 0) + 1), a),
      {},
    );
    Object.entries(styles).forEach(([status, [label, color]]) => {
      const count = counts[status] || 0;
      if (!count) return;
      const button = el("button");
      button.style.setProperty("--status", color);
      button.title = `${label}: ${count}`;
      button.setAttribute("aria-label", `סינון ${label}: ${count}`);
      button.style.flex = count;
      button.onclick = () => applyView(status);
      $("status-bar").append(button);
      const legend = el("button");
      legend.style.setProperty("--status", color);
      legend.append(
        el("span", "dot"),
        document.createTextNode(label),
        el("b", "", number(count)),
      );
      legend.onclick = () => applyView(status);
      $("legend").append(legend);
    });
    tabViews.forEach((view) => {
      const button = el("button", "", views[view].label);
      button.dataset.view = view;
      button.setAttribute("aria-pressed", "false");
      button.append(el("span", "", number(views[view].items.length)));
      button.onclick = () => applyView(view);
      $("tabs").append(button);
    });
  }
  // Unmatched LAMAS names are presented as a single compact, dense list at the
  // bottom of the page rather than one near-empty table row each.
  function renderMissingOfficial() {
    const block = $("official-missing-block");
    const list = $("omb-list");
    if (!block || !list) return;
    const names = data.missingOfficial || [];
    if (!names.length) {
      block.hidden = true;
      return;
    }
    block.hidden = false;
    $("omb-count").textContent = number(names.length);
    list.replaceChildren();
    names
      .slice()
      .sort((a, b) => a.localeCompare(b, "he"))
      .forEach((name) => {
        const chip = el("button", "omb-chip", name);
        chip.type = "button";
        chip.setAttribute(
          "aria-label",
          `חיפוש "${name}" ב־GovMap`,
        );
        chip.onclick = () => {
          navigateGov(name);
          $("gov-map").scrollIntoView({ behavior: "smooth", block: "center" });
        };
        list.append(chip);
      });
  }
  function setupMap() {
    map = L.map("osm-map", {
      zoomControl: false,
      scrollWheelZoom: true,
      attributionControl: true,
    });
    L.control.zoom({ position: "topleft" }).addTo(map);
    L.control.scale({ position: "bottomleft", imperial: false }).addTo(map);
    let tileLoaded = false;
    const tiles = L.tileLayer(
      "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
      {
        maxZoom: 19,
        attribution:
          '&copy; <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">OpenStreetMap contributors</a>',
      },
    );
    tiles.on("tileload", () => {
      tileLoaded = true;
      $("tile-warning").hidden = true;
    });
    tiles.on("tileerror", () => {
      if (!tileLoaded) $("tile-warning").hidden = false;
    });
    tiles.addTo(map);
    setTimeout(() => {
      if (!tileLoaded) $("tile-warning").hidden = false;
    }, 7000);
    layers = entries.map((entry, i) => {
      const layer = L.polyline(data.geometry[i] || [], {
        color: styles[entry.status][1],
        weight: 3,
        opacity: 0.9,
        lineCap: "round",
      }).addTo(map);
      layer.bindTooltip(document.createTextNode(entry.osm), {
        direction: "top",
      });
      layer.on("click", () =>
        select(filtered.find((item) => item.ids.includes(i)) || entry),
      );
      return layer;
    });
    cityBounds = L.featureGroup(layers).getBounds();
    if (cityBounds.isValid()) map.fitBounds(cityBounds, { padding: [15, 15] });
    else {
      cityBounds = null;
      map.setView([31.5, 34.9], 8);
      $("tile-warning").hidden = false;
      $("tile-warning").textContent =
        "לעמוד זה אין גאומטריית רחובות להצגה. הטבלה והחיפוש פעילים.";
    }
  }
  function paintMap() {
    // A map-library or tile failure must never disable the data table.
    if (!map || !layers) return;
    const visibleIds = new Set(filtered.flatMap((e) => e.ids));
    const activeIds = new Set(state.selected ? state.selected.ids : []);
    const noGeometry = filtered.length > 0 && visibleIds.size === 0;
    layers.forEach((layer, i) => {
      const visible = visibleIds.has(i);
      const selected = activeIds.has(i);
      layer.setStyle({
        color: state.colors ? styles[entries[i].status][1] : "#687e70",
        weight: selected ? 7 : visible ? 3 : 1.5,
        opacity: selected ? 1 : visible ? (activeIds.size ? 0.3 : 0.9) : 0.08,
        interactive: visible,
      });
      // Leaflet's path interactivity is DOM based once created.
      if (layer.getElement())
        layer.getElement().style.pointerEvents = visible ? "auto" : "none";
      if (selected) layer.bringToFront();
    });
    $("no-geometry").hidden = !noGeometry;
  }
  function applyView(view) {
    if (!views[view]) return;
    if (view === "all") {
      // "All names" must actually restore all names, not keep hidden filters.
      state.query = "";
      $("search").value = "";
      resetScoreFilter();
      state.sort = "name-asc";
      state.pageSize = "all";
    }
    state.view = view;
    state.page = 0;
    clearSelection();
    render();
  }
  function render() {
    const view = views[state.view];
    filtered = state.scoreInvalid
      ? []
      : view.items.filter(
          (entry) =>
            matches(entry) &&
            Scores.matchesScore(
              entry.score,
              state.scoreMode,
              state.minScore,
              state.maxScore,
            ),
        );
    if (state.sort !== "default") filtered.sort(compareEntries);
    // Keep a chosen street visible only if it still belongs to the filtered set.
    if (
      state.selected &&
      !filtered.some((entry) => entry.key === state.selected.key)
    )
      clearSelection();
    // Unmatched LAMAS names live in a compact block at the bottom of the page,
    // so this view skips the near-empty full table and just reveals that block.
    if (state.view === "official-missing") {
      renderMissingOfficial();
      $("findings").classList.add("hide-table");
      $("current-view").textContent = view.label;
      $("map-count").textContent = number(filtered.length);
      paintMap();
      $("official-missing-block").scrollIntoView({
        behavior: "smooth",
        block: "start",
      });
      return;
    }
    $("findings").classList.remove("hide-table");
    const officialView =
      state.view.startsWith("official") && state.view !== "official-missing";
    $("score-filter-note").textContent = officialView
      ? "בקוד עם כמה שמות OSM מוצג הציון הנמוך הזמין; הסינון והמיון פועלים לפיו. 0–100, לא אחוז ודאות."
      : "0–100 · ציון האלגוריתם להתאמה או למועמד, לא אחוז ודאות. הזנת טווח מציגה רק רשומות עם ציון.";
    $("sort-order").value = state.sort;
    ["name", "official", "score", "status"].forEach((key) => {
      const direction =
        state.sort === `${key}-asc`
          ? "ascending"
          : state.sort === `${key}-desc`
            ? "descending"
            : "none";
      $(key + "-heading").setAttribute("aria-sort", direction);
      $(key + "-sort-icon").textContent =
        direction === "ascending"
          ? "↑"
          : direction === "descending"
            ? "↓"
            : "↕";
      $("sort-" + key).setAttribute(
        "aria-label",
        `מיון לפי ${key === "score" ? "ציון" : key === "name" ? "שם OSM" : key === "official" ? "שם למ״ס" : "סטטוס"}: ${direction === "ascending" ? "סדר יורד" : "סדר עולה"}`,
      );
    });
    $("table-view-title").textContent =
      `${view.label} · ${number(filtered.length)}`;
    $("sort-feedback").textContent =
      `מיון: ${sortLabels[state.sort]}${state.sort.startsWith("score-") ? " · ללא ציון בסוף" : ""}`;
    const filters = [];
    if (state.query) filters.push(`חיפוש: ״${$("search").value}״`);
    if (state.scoreMode === "scored")
      filters.push(`ציון ${state.minScore ?? 0}–${state.maxScore ?? 100}`);
    if (state.scoreMode === "missing") filters.push("ללא ציון בלבד");
    if (state.scoreInvalid) filters.push("טווח ציונים לא תקין");
    $("active-filters").hidden = !filters.length;
    $("filter-description").textContent = `סינון פעיל: ${filters.join(" · ")}`;
    $("page-size").value = String(state.pageSize);
    document.querySelectorAll("[data-view]").forEach((button) => {
      button.setAttribute(
        "aria-pressed",
        String(button.dataset.view === state.view),
      );
    });
    $("current-view").textContent = view.label;
    $("map-count").textContent = number(filtered.length);
    $("table-description").textContent = view.description;
    $("results").textContent =
      `${number(filtered.length)} ${state.view.startsWith("official") ? "שמות / קודים רשמיים" : "שמות OSM"}`;
    $("name-heading-label").textContent =
      state.view === "official-missing" ? "שם ב־OSM (לא זוהה)" : "שם ב־OSM";
    $("rows").replaceChildren();
    filtered
      .slice(state.page * pageSize(), (state.page + 1) * pageSize())
      .forEach((entry) => {
        const tr = el(
          "tr",
          state.selected && entry.key === state.selected.key ? "selected" : "",
        );
        tr.append(
          el("td", "", entry.osm || "—"),
          el("td", "", entry.official || "—"),
        );
        const statusCell = el("td");
        statusCell.append(badge(entry));
        const actionCell = el("td");
        const actionsWrap = el("div", "row-actions");
        const editHref = osmEditHrefForEntry(entry);
        if (editHref) {
          const editLink = el("a", "row-edit", "ערוך ↗");
          editLink.href = editHref;
          editLink.target = "_blank";
          editLink.rel = "noopener noreferrer";
          editLink.title = `עריכת ${entry.osm || entry.official} ב־OpenStreetMap`;
          editLink.setAttribute(
            "aria-label",
            `עריכת ${entry.osm || entry.official} ב־OpenStreetMap`,
          );
          editLink.onclick = (event) => event.stopPropagation();
          actionsWrap.append(editLink);
        }
        const segments = reportSegments(entry);
        if (segments.length === 1) {
          actionsWrap.append(reportLink(segments[0], "דיווח על בעיה ↗"));
        } else if (segments.length > 1) {
          const report = el("button", "row-report", "דיווח על מקטע ⚑");
          report.type = "button";
          report.setAttribute("aria-label", `בחירת מקטע לדיווח על בעיה ברחוב ${entry.osm || entry.official}`);
          report.onclick = (event) => {
            event.stopPropagation();
            select(entry);
            $("segment-reports").scrollIntoView({ behavior: "smooth", block: "center" });
          };
          actionsWrap.append(report);
        }
        const button = el("button", "row-open", "לפרטים ←");
        button.setAttribute(
          "aria-label",
          `פרטים על ${entry.osm || entry.official}`,
        );
        actionsWrap.append(button);
        actionCell.append(actionsWrap);
        const scoreCell = el("td", "score-cell");
        scoreCell.append(scoreDisplay(entry));
        tr.append(
          scoreCell,
          statusCell,
          el("td", "", reason(entry, true)),
          actionCell,
        );
        tr.onclick = () => select(entry);
        $("rows").append(tr);
      });
    $("empty").hidden = filtered.length > 0;
    $("page-info").textContent = !filtered.length
      ? "0 ממצאים"
      : state.pageSize === "all"
        ? `כל ${number(filtered.length)} השורות מוצגות בטבלה`
        : `${number(state.page * pageSize() + 1)}–${number(Math.min((state.page + 1) * pageSize(), filtered.length))} מתוך ${number(filtered.length)}`;
    const first = filtered[0];
    $("first-row-summary").textContent = first
      ? `ראשון בטבלה: ${first.osm || first.official} · ציון: ${first.score === null ? "לא זמין" : number(first.score)}`
      : "אין שורות להצגה במסננים הנוכחיים";
    $("prev").disabled = state.page === 0;
    $("next").disabled = (state.page + 1) * pageSize() >= filtered.length;
    $("export").disabled = !filtered.length;
    paintMap();
  }
  function clearSelection() {
    state.selected = null;
    $("selection").hidden = true;
    if ($("selected-steps")) $("selected-steps").replaceChildren();
  }
  function focusSelected(scroll = false) {
    if (!map || !layers || !state.selected || !state.selected.ids.length)
      return;
    const bounds = L.featureGroup(
      state.selected.ids.map((i) => layers[i]),
    ).getBounds();
    if (!bounds.isValid()) return;
    map.fitBounds(bounds, { padding: [65, 65], maxZoom: 17 });
    if (scroll)
      $("osm-map").scrollIntoView({ behavior: "smooth", block: "center" });
  }
  function renderTechnical(entry, proc = buildMatchProcedure(entry)) {
    const r = entry.raw;
    const info = entryMatchInfo(entry);
    const hasValue = (value) =>
      value !== null && value !== undefined && value !== "";
    const segments = entry.ids.reduce(
      (total, id) => total + (data.geometry[id] || []).length,
      0,
    );
    const aiConfVal = r && hasValue(r[6]) ? String(r[6]) : info.rawAiConf;
    const fields = [
      ["קוד רחוב למ״ס", entry.code || "אין התאמה מאושרת"],
      ["שיטת התאמה", proc.engineLabel],
      [
        "ציון התאמת שמות (0–100)",
        entry.score === null ? "לא זמין" : number(entry.score),
      ],
      ["סטטוס", styles[entry.status][0]],
      ["תוצאת שער אימות", proc.gateText],
      [
        "ביטחון שדיווח AI (0–1)",
        aiConfVal || "לא זמין",
      ],
      ["מקטעי OSM בתצוגה", number(segments)],
    ];
    if (info.matchedAlias)
      fields.push(["שם נרדף תואם בלמ״ס", info.matchedAlias]);
    if (info.orig) fields.push(["תגית name המקורית", info.orig]);
    if (info.norm && compareKey(info.norm) !== compareKey(entry.osm))
      fields.push(["שם מנורמל להשוואה", info.norm]);
    if (info.aiCandName && (entry.status === "unmatched" || info.aiCandName !== entry.official))
      fields.push(["מועמד שבחן AI", info.aiCandName]);
    if (r && hasValue(r[5]) && String(r[5]) !== String(entry.code))
      fields.push(["קוד הרחוב שהציע AI", r[5]]);
    if (entry.ids.length > 1)
      fields.push([
        "טווח ציונים בקוד המקובץ",
        entry.score === null ? "לא זמין" : `${entry.score}–${entry.scoreMax}`,
      ]);
    if (r && hasValue(r[7])) fields.push(["אימות גאוגרפי", r[7]]);
    if (r && hasValue(r[8])) fields.push(["מרחק מעוגן התאמה", `${r[8]} מ׳`]);
    if (entry.status === "border-spillover" && Array.isArray(info.spillover)) {
      const [spCity, spId, spName, spPct] = info.spillover;
      if (spCity) fields.push(["יישוב שכן תואם", spCity]);
      if (spId) fields.push(["קוד למ״ס ביישוב השכן", String(spId)]);
      if (spName) fields.push(["שם רשמי ביישוב השכן", spName]);
      if (spPct !== undefined && spPct !== null && spPct !== "")
        fields.push(["אחוז מקטע ביישוב זה", `${spPct}%`]);
    }
    $("technical").replaceChildren();
    fields.forEach(([label, value]) => {
      const item = el("div", "technical-item");
      const term = el("dt");
      label.split(/(\d+–\d+)/).forEach((part) => {
        if (/^\d+–\d+$/.test(part)) {
          const range = el("bdi", "", part);
          range.dir = "ltr";
          term.append(range);
        } else term.append(document.createTextNode(part));
      });
      const definition = el("dd", "", value);
      if (/^\d+(?:\.\d+)?–\d+(?:\.\d+)?$/.test(String(value))) {
        definition.dir = "ltr";
        definition.style.textAlign = "right";
      }
      item.append(term, definition);
      $("technical").append(item);
    });
    const osmIds = entryOsmIds(entry);
    const center = entryCenter(entry);
    const fallbackEdit = osmEditUrl("", center);
    if (osmIds.length || fallbackEdit) {
      const editItem = el("div", "technical-item technical-edit");
      const term = el("dt", "", "עריכת שם ב־OSM");
      const definition = el("dd");
      const list = el("div", "osm-edit-list");
      if (osmIds.length) {
        const limit = 8;
        osmIds.slice(0, limit).forEach((rawId) => {
          const url = osmEditUrl(rawId, center);
          if (!url) return;
          const a = el("a", "osm-chip-link", `${rawId} ↗`);
          a.href = url;
          a.target = "_blank";
          a.rel = "noopener noreferrer";
          a.title = `פתיחת ${rawId} לעריכה ב־OpenStreetMap`;
          list.append(a);
        });
        if (osmIds.length > limit) {
          list.append(
            el("span", "osm-more", `+${number(osmIds.length - limit)} מקטעים`),
          );
        }
      } else {
        const a = el("a", "osm-chip-link", "פתיחת האזור בעורך ↗");
        a.href = fallbackEdit;
        a.target = "_blank";
        a.rel = "noopener noreferrer";
        list.append(a);
      }
      definition.append(list);
      editItem.append(term, definition);
      $("technical").append(editItem);
    }
    $("technical-source").textContent =
      `מקור: תוצאות ההתאמה של ${data.meta.place}. ציון התאמת השמות אינו ביטחון מודל ה־AI ואינו אחוז ודאות.${entry.ids.length > 1 ? " בקוד מקובץ הציון והסטטוס מתייחסים להתאמה בעלת הציון הנמוך הזמין." : ""} ${data.geometryNote || ""}`.trim();
  }
  function renderMatchSteps(steps) {
    const container = $("selected-steps");
    if (!container) return;
    container.replaceChildren(
      ...steps.map((step, index) => {
        const li = el("li", "match-step");
        li.dataset.state = step.state || "info";
        const num = el("span", "match-step-num", String(index + 1));
        const body = el("div", "match-step-body");
        body.append(
          el("strong", "match-step-title", step.title),
          el("span", "match-step-detail", step.detail),
        );
        li.append(num, body);
        return li;
      }),
    );
  }
  function select(entry, selectedSegment = "") {
    state.selected = entry;
    renderReports(entry, selectedSegment);
    $("selection").hidden = false;
    $("selection-title").textContent = entry.osm || entry.official;
    $("selected-osm").textContent = entry.osm || "לא זוהה רחוב בנתוני OSM";
    const info = entryMatchInfo(entry);
    let officialDisplay;
    if (entry.status === "border-spillover" && Array.isArray(info.spillover) && info.spillover[0]) {
      const [spCity, spId, spName] = info.spillover;
      officialDisplay = `${spName || entry.osm} (גלישת גבול · ${spCity}${spId ? `, קוד ${spId}` : ""})`;
    } else if (entry.official) {
      officialDisplay =
        entry.status === "unmatched"
          ? `${entry.official} (מועמד שלא אושר)`
          : entry.official;
    } else if (info.aiCandName) {
      officialDisplay = `${info.aiCandName} (מועמד AI שלא אושר)`;
    } else {
      officialDisplay = "לא זוהה שם רשמי";
    }
    $("selected-official").textContent = officialDisplay;
    const proc = buildMatchProcedure(entry);
    $("selected-reason").textContent = proc.summary;
    renderMatchSteps(proc.steps);
    $("locate-osm").disabled = !entry.ids.some(
      (id) => data.geometry[id] && data.geometry[id].length,
    );
    const editUrl = osmEditHrefForEntry(entry);
    const editBtn = $("edit-osm");
    if (editBtn) {
      if (editUrl) {
        editBtn.href = editUrl;
        editBtn.hidden = false;
        editBtn.title = `פתיחת עורך OSM (iD) עבור ${entry.osm || entry.official}`;
      } else {
        editBtn.removeAttribute("href");
        editBtn.hidden = true;
      }
    }
    $("selected-score").replaceChildren(scoreDisplay(entry));
    renderTechnical(entry, proc);
    render();
    focusSelected();
    $("selection").scrollIntoView({ behavior: "smooth", block: "nearest" });
  }
  function reset() {
    state.query = "";
    $("search").value = "";
    resetScoreFilter();
    state.pageSize = "all";
    applyView("all");
    if (map && cityBounds) map.fitBounds(cityBounds, { padding: [15, 15] });
  }
  function exportCSV() {
    const safe = (v) => {
      let text = String(v == null ? "" : v);
      if (/^[\s]*[=+@-]/.test(text) || /^[\t\r\n]/.test(text))
        text = "'" + text;
      return '"' + text.replace(/"/g, '""') + '"';
    };
    const rows = [
      [
        "שם OSM",
        "שם למ״ס / מועמד",
        "קוד למ״ס סופי",
        "ציון התאמה (0–100; בקוד מקובץ: הנמוך הזמין)",
        "ציון מרבי בקוד מקובץ",
        "סטטוס",
        "למה זה סומן",
      ],
      ...filtered.map((e) => [
        e.osm,
        e.official,
        e.code,
        e.score === null ? "לא זמין" : e.score,
        e.scoreMax === null ? "לא זמין" : e.scoreMax,
        styles[e.status][0],
        reason(e, true),
      ]),
    ];
    const blob = new Blob(
      ["\uFEFF" + rows.map((row) => row.map(safe).join(",")).join("\r\n")],
      { type: "text/csv;charset=utf-8" },
    );
    const url = URL.createObjectURL(blob);
    const anchor = el("a");
    anchor.href = url;
    anchor.download = `${String(data.meta.place).replace(/[\\/:*?"<>|\s]+/g, "_")}-streets.csv`;
    anchor.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  function bindEvents() {
    $("score-min").oninput = updateScoreFilter;
    $("score-max").oninput = updateScoreFilter;
    $("score-mode").onchange = () => {
      const mode = $("score-mode").value;
      if (mode !== "scored") {
        $("score-min").value = "";
        $("score-max").value = "";
      }
      updateScoreFilter(false);
    };
    $("clear-scores").onclick = () => {
      resetScoreFilter();
      state.page = 0;
      clearSelection();
      render();
    };
    $("sort-order").onchange = () => setSort($("sort-order").value);
    document.querySelectorAll("[data-sort-key]").forEach((button) => {
      button.onclick = () =>
        setSort(
          state.sort === `${button.dataset.sortKey}-asc`
            ? `${button.dataset.sortKey}-desc`
            : `${button.dataset.sortKey}-asc`,
        );
    });
    $("page-size").onchange = () => {
      state.pageSize =
        $("page-size").value === "all" ? "all" : Number($("page-size").value);
      state.page = 0;
      render();
    };
    $("clear-table-filters").onclick = () => {
      state.query = "";
      $("search").value = "";
      resetScoreFilter();
      state.page = 0;
      clearSelection();
      render();
    };
    document
      .querySelectorAll(".metric-card, .snapshot [data-view]")
      .forEach(
        (button) => (button.onclick = () => applyView(button.dataset.view)),
      );
    $("search").oninput = (event) => {
      state.query = normalized(event.target.value);
      state.page = 0;
      clearSelection();
      render();
    };
    $("reset").onclick = reset;
    $("empty-reset").onclick = reset;
    $("fit-city").onclick = () => {
      if (map && cityBounds) map.fitBounds(cityBounds, { padding: [15, 15] });
    };
    $("gov-city").onclick = () => navigateGov();
    $("dismiss-gov-help").onclick = () => {
      $("gov-help").hidden = true;
    };
    // Cross-origin iframe load events cannot prove that a usable map rendered.
    // Offer a dismissible, conditional-language hint rather than claiming success.
    setTimeout(() => {
      $("gov-help").hidden = false;
    }, 9000);
    $("locate-gov").onclick = () => {
      if (state.selected)
        navigateGov(state.selected.osm || state.selected.official);
      $("gov-map").scrollIntoView({ behavior: "smooth", block: "center" });
    };
    $("locate-osm").onclick = () => focusSelected(true);
    $("close-selection").onclick = () => {
      clearSelection();
      render();
    };
    $("layers-toggle").onclick = () => {
      state.colors = !state.colors;
      $("layers-toggle").setAttribute("aria-pressed", String(state.colors));
      $("layers-toggle").textContent = state.colors
        ? "הסתרת צבעי התאמה"
        : "הצגת צבעי התאמה";
      paintMap();
    };
    $("prev").onclick = () => {
      if (state.page > 0) {
        state.page--;
        render();
      }
    };
    $("next").onclick = () => {
      if ((state.page + 1) * pageSize() < filtered.length) {
        state.page++;
        render();
      }
    };
    $("export").onclick = exportCSV;
    document.addEventListener("keydown", (event) => {
      const editing =
        /INPUT|TEXTAREA|SELECT/.test(event.target.tagName) ||
        event.target.isContentEditable;
      if (event.key === "/" && !editing) {
        event.preventDefault();
        $("search").focus();
      }
      if (event.key === "Escape" && !editing) {
        clearSelection();
        render();
      }
    });
  }
  function openReportDeepLink() {
    const params = new URLSearchParams(window.location.hash.slice(1));
    const rawId = params.get("osm");
    const internalId = params.get("segment");
    const street = params.get("street");
    if (!rawId && !internalId && !street) return;
    const parsed = rawId ? window.SegmentReports.parseId(rawId) : null;
    const key = rawId ? (parsed && parsed.key) : internalId;
    const entry = rawId || internalId
      ? key && entries.find((item) => (!street || item.osm === street) && reportSegments(item).some((segment) => segment.rawId === key))
      : street ? entries.find((item) => item.osm === street) : null;
    if (!entry) {
      $("app-status").textContent = "המקטע שבקישור לא נמצא בנתונים הנוכחיים; ייתכן שהנתונים השתנו.";
      return;
    }
    // Clear filters and pagination so the referenced result is always visible.
    $("app-status").textContent = `הטבלה והמיון פעילים · ${number(entries.length)} שמות OSM נטענו`;
    applyView("all");
    select(entry, key || "");
    const target = $("reported-segment") || $("segment-reports");
    target.scrollIntoView({ behavior: "smooth", block: "center" });
  }
  function embedded(id) {
    const node = $(id);
    if (!node) throw new Error(`Missing embedded data: ${id}`);
    return JSON.parse(node.textContent);
  }
  // Lines are stored as integer degrees * 1e5, delta-encoded after the first
  // point (see settlement_page.py); Leaflet needs [lat, lon] pairs.
  function decodeLine(flat) {
    const points = [];
    let lat = 0;
    let lon = 0;
    for (let i = 0; i + 1 < flat.length; i += 2) {
      lat += flat[i];
      lon += flat[i + 1];
      points.push([lat / 1e5, lon / 1e5]);
    }
    return points;
  }
  function readEmbeddedData() {
    const room = embedded("room-data");
    if (room.geometryEncoding === "delta-e5")
      room.geometry = room.geometry.map((lines) => lines.map(decodeLine));
    return {
      meta: embedded("page-meta"),
      records: embedded("street-records"),
      ...room,
    };
  }
  async function init() {
    try {
      data = readEmbeddedData();
      if (!Scores || !window.SegmentReports) throw new Error("A required helper could not be loaded");
      // Initialize the table first. Leaflet is optional for all table operations.
      setupModels();
      setupOverview();
      renderMissingOfficial();
      bindEvents();
      render();
      $("app-status").dataset.state = "ready";
      $("app-status").textContent =
        `הטבלה והמיון פעילים · ${number(entries.length)} שמות OSM נטענו`;
      try {
        if (typeof L === "undefined") throw new Error("Leaflet unavailable");
        setupMap();
        paintMap();
      } catch (mapError) {
        console.warn("Map unavailable; table remains usable:", mapError);
        $("tile-warning").hidden = false;
        $("tile-warning").textContent =
          "לא ניתן לטעון את המפה. הטבלה, החיפוש והמיון פעילים ללא מפה.";
        $("fit-city").disabled = true;
      }
      navigateGov();
      window.addEventListener("hashchange", openReportDeepLink);
      openReportDeepLink();
    } catch (error) {
      console.error(error);
      $("app-status").dataset.state = "error";
      $("app-status").textContent =
        "כלי הטבלה לא נטענו — המיון אינו פעיל.";
      $("fatal").hidden = false;
      $("fatal").textContent =
        "לא ניתן לטעון את נתוני העמוד. יש לוודא שתיקיית assets זמינה לצד תיקיית HTML ולרענן את העמוד.";
    }
  }
  init();
})();
