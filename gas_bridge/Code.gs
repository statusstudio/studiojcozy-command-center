/**
 * StudioJCozy Cloud Bridge — Google Apps Script Web App
 * Connects our 24/7 Rust Cloud Server directly to:
 *   1. StudioJCozy_Factory_Queue Google Sheet (Read queue, Add golden keywords, Approve/Reject)
 *   2. Google Drive ETSY/Factory_Output (List READY_FOR_QC files + cover thumbnails for Android QC)
 *   3. Next 6/day Auto-Schedule slot calculator
 *
 * Deploy as Web App -> Execute as: Me -> Who has access: Anyone (protected by BRIDGE_SECRET).
 */
const SHEET_ID = "1atOfk9dRMcjrcA8u_1Cfqpz9uIVqAyWIu6srpzX4PQo";
const SLOTS_PER_DAY = ["07:00", "08:00", "20:30", "21:30", "22:30", "23:30"];

function doPost(e) {
  try {
    const req = JSON.parse(e.postData.contents || "{}");
    const secret = PropertiesService.getScriptProperties().getProperty("BRIDGE_SECRET") || "";
    if (secret && req.secret !== secret) {
      return jsonOut({ ok: false, error: "Invalid BRIDGE_SECRET" });
    }
    const action = req.action || "";
    const p = req.payload || {};

    if (action === "list_queue") return jsonOut(handleListQueue());
    if (action === "add_queue") return jsonOut(handleAddQueue(p));
    if (action === "inspect_drive_folder") return jsonOut(handleInspectFolder(p));
    if (action === "approve_and_schedule") return jsonOut(handleApproveSchedule(p));
    if (action === "reject_job") return jsonOut(handleRejectJob(p));

    return jsonOut({ ok: false, error: "Unknown action: " + action });
  } catch (err) {
    return jsonOut({ ok: false, error: String(err) });
  }
}

function jsonOut(obj) {
  return ContentService.createTextOutput(JSON.stringify(obj))
    .setMimeType(ContentService.MimeType.JSON);
}

function getQueueSheet() {
  return SpreadsheetApp.openById(SHEET_ID).getSheets()[0];
}

function handleListQueue() {
  const sh = getQueueSheet();
  const vals = sh.getDataRange().getValues();
  const jobs = [];
  for (let i = 1; i < vals.length; i++) {
    const r = vals[i];
    if (!r[0]) continue;
    const driveUrl = String(r[7] || "");
    const m = driveUrl.match(/folders\/([A-Za-z0-9_-]+)/);
    jobs.push({
      row: i + 1,
      job_id: String(r[0] || ""),
      keyword: String(r[1] || ""),
      brand: String(r[2] || ""),
      comp_summary: String(r[3] || ""),
      target_price: String(r[4] || ""),
      status: String(r[6] || ""),
      drive_url: driveUrl,
      folder_id: m ? m[1] : "",
      etsy_url: String(r[8] || ""),
      notes: String(r[9] || "")
    });
  }
  return { ok: true, count: jobs.length, jobs: jobs };
}

function handleAddQueue(p) {
  const kw = String(p.keyword || "").trim();
  if (!kw) return { ok: false, error: "Empty keyword" };
  const sh = getQueueSheet();
  const vals = sh.getDataRange().getValues();
  let maxNum = 0;
  for (let i = 1; i < vals.length; i++) {
    const jid = String(vals[i][0] || "");
    const m = jid.match(/JOB-(\d+)/i);
    if (m) maxNum = Math.max(maxNum, parseInt(m[1], 10));
    if (String(vals[i][1] || "").trim().toLowerCase() === kw.toLowerCase()) {
      return { ok: true, duplicate: true, job_id: jid, message: "มีคีย์นี้ในคิวแล้ว (" + jid + ")" };
    }
  }
  const nextId = "JOB-" + String(maxNum + 1).padStart(3, "0");
  const comp = p.comp || 0;
  const maxFav = p.max_fav || 0;
  const maxViews = p.max_views || 0;
  const medP = Number(p.med_price || 3.99);
  const priceStr = medP >= 5.5 ? "$4.99 ($16.63 list)" : "$3.99 ($13.30 list)";
  const note = "ADDED FROM ANDROID APP | " + (p.tier || "GOLDEN") + " (comp=" + comp + ") | Master Berry Goose + Hero #1 Close-Up + Zoom Callout + 2K Native I2I + 30-slot Procreate";

  sh.appendRow([
    nextId, kw, kw,
    "comp=" + comp + ", max_fav=" + maxFav + ", views=" + maxViews + ", med=$" + medP.toFixed(2),
    priceStr, "Master Berry Goose", "PENDING", "", "", note
  ]);
  return { ok: true, duplicate: false, job_id: nextId, target_price: priceStr };
}

function handleInspectFolder(p) {
  const fid = String(p.folder_id || "").trim();
  if (!fid) return { ok: false, error: "Missing folder_id" };
  const folder = DriveApp.getFolderById(fid);
  const covers = [], zips = [], videos = [], docs = [];

  function walkFolder(fld, depth) {
    if (depth > 2) return;
    const files = fld.getFiles();
    while (files.hasNext()) {
      const f = files.next();
      const name = f.getName();
      if (name.indexOf("_OLD_") === 0 || name.indexOf(".") === 0) continue;
      const low = name.toLowerCase();
      const rec = {
        id: f.getId(),
        name: name,
        size_bytes: f.getSize(),
        url: f.getUrl(),
        thumb: "https://drive.google.com/thumbnail?id=" + f.getId() + "&sz=w600"
      };
      if (low.endsWith(".zip")) zips.push(rec);
      else if (low.endsWith(".mp4")) videos.push(rec);
      else if ((low.endsWith(".jpg") || low.endsWith(".jpeg") || low.endsWith(".png")) && (low.indexOf("cover") >= 0 || /^\d{2}/.test(name))) covers.push(rec);
      else if (low.endsWith(".docx") || low.endsWith(".txt")) docs.push(rec);
    }
    const subs = fld.getFolders();
    while (subs.hasNext()) {
      walkFolder(subs.next(), depth + 1);
    }
  }
  walkFolder(folder, 0);
  covers.sort((a, b) => a.name.localeCompare(b.name));
  return { ok: true, job_id: p.job_id || "", folder_name: folder.getName(), covers: covers, zips: zips, videos: videos, docs: docs };
}

function findNextOpenSlot(vals) {
  const used = {};
  for (let i = 1; i < vals.length; i++) {
    const note = String(vals[i][9] || "");
    const m = note.match(/PUBLISH_AT:\s*(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2})/);
    if (m) used[m[1]] = true;
  }
  const now = new Date();
  for (let d = 0; d < 30; d++) {
    const dt = new Date(now.getTime() + d * 86400000);
    const ymd = Utilities.formatDate(dt, "Asia/Bangkok", "yyyy-MM-dd");
    for (let s = 0; s < SLOTS_PER_DAY.length; s++) {
      const slot = ymd + " " + SLOTS_PER_DAY[s];
      if (!used[slot]) return slot;
    }
  }
  return Utilities.formatDate(new Date(now.getTime() + 86400000), "Asia/Bangkok", "yyyy-MM-dd") + " 20:30";
}

function handleApproveSchedule(p) {
  const jid = String(p.job_id || "").trim();
  const sh = getQueueSheet();
  const vals = sh.getDataRange().getValues();
  for (let i = 1; i < vals.length; i++) {
    if (String(vals[i][0] || "").trim() === jid) {
      const slot = p.publish_at || findNextOpenSlot(vals);
      sh.getRange(i + 1, 7).setValue("APPROVED_FOR_UPLOAD");
      sh.getRange(i + 1, 10).setValue("PUBLISH_AT: " + slot + " | APPROVED FROM ANDROID APP | " + String(vals[i][9] || ""));
      return { ok: true, job_id: jid, publish_at: slot, status: "APPROVED_FOR_UPLOAD" };
    }
  }
  return { ok: false, error: "Job not found: " + jid };
}

function handleRejectJob(p) {
  const jid = String(p.job_id || "").trim();
  const reason = String(p.reason || "Needs visual/QC fix").trim();
  const sh = getQueueSheet();
  const vals = sh.getDataRange().getValues();
  for (let i = 1; i < vals.length; i++) {
    if (String(vals[i][0] || "").trim() === jid) {
      sh.getRange(i + 1, 7).setValue("NEEDS_FIX");
      sh.getRange(i + 1, 10).setValue("REJECTED FROM ANDROID: " + reason + " | " + String(vals[i][9] || ""));
      return { ok: true, job_id: jid, status: "NEEDS_FIX" };
    }
  }
  return { ok: false, error: "Job not found: " + jid };
}
