/* Helpers for issue drafts and shareable OSM segment links. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.SegmentReports = factory();
})(typeof window !== "undefined" ? window : globalThis, function () {
  "use strict";
  function parseId(raw) {
    const match = /^([wrn])?(\d+)$/i.exec(String(raw || "").trim());
    if (!match) return null;
    const prefix = (match[1] || "w").toLowerCase();
    return { key: `${prefix}${match[2]}`, id: match[2], kind: { w: "way", r: "relation", n: "node" }[prefix] };
  }
  function deepLink(page, raw, street) {
    const url = new URL(page);
    url.search = "";
    const parsed = parseId(raw);
    const params = new URLSearchParams();
    if (parsed) params.set("osm", parsed.key);
    else if (raw) params.set("segment", String(raw));
    params.set("street", street || "ללא שם");
    url.hash = params.toString();
    return url.href;
  }
  function issueUrl({ page, place, street, rawId, official, code, status }) {
    const parsed = parseId(rawId);
    const osmUrl = parsed ? `https://www.openstreetmap.org/${parsed.kind}/${parsed.id}` : "";
    const segment = parsed ? `${parsed.key} (${osmUrl})` : rawId ? `${rawId} (מזהה מקטע בנתונים; אינו מזהה אובייקט OSM מזוהה)` : "לא זוהה מזהה מקטע בנתונים — נא לציין מיקום בתיאור";
    const body = [
      "## פרטי הדיווח",
      `- יישוב: ${place}`,
      `- שם הרחוב ב־OSM: ${street || "ללא שם"}`,
      `- מקטע OSM: ${segment}`,
      `- שם למ״ס / מועמד להתאמה: ${official || "לא זמין"}`,
      `- קוד רחוב למ״ס: ${code || "אין התאמה מאושרת"}`,
      `- סטטוס ההתאמה: ${status || "לא זמין"}`,
      `- קישור לתוצאה באתר: ${deepLink(page, rawId, street || "ללא שם")}`,
      "",
      "## מה הבעיה?",
      "[נא לתאר את הבעיה במקטע ואת המיקום המדויק, אם יש צורך.]",
      "",
      "## מה התוצאה הנכונה לדעתך?",
      "[נא לציין את השם או קוד הרחוב הנכון ולצרף מקור או קישור תומך, אם ידוע.]",
    ].join("\n");
    const params = new URLSearchParams({ title: `דיווח על מקטע רחוב: ${place} — ${street || "ללא שם"}${rawId ? ` (${parsed ? parsed.key : rawId})` : ""}`, body });
    return `https://github.com/baobabprince/streets_name_id/issues/new?${params}`;
  }
  return { parseId, deepLink, issueUrl };
});
