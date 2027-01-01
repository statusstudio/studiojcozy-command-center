use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, FixedOffset, Utc};
use regex::Regex;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    env, fs,
    io::Cursor,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::sync::RwLock;
use tower_http::{cors::CorsLayer, services::ServeDir};
use web_push::{
    ContentEncoding, HyperWebPushClient, SubscriptionInfo, VapidSignatureBuilder, WebPushClient,
    WebPushMessageBuilder,
};

#[derive(Clone)]
struct AppState {
    http: Client,
    etsy_api_key: String,
    etsy_client_id: String,
    etsy_shop_id: String,
    app_pin: String,
    ntfy_topic: String,
    gas_bridge_url: String,
    gas_bridge_secret: String,
    etsy_receipts_url: String,
    vapid_public_key: String,
    local_cfg_path: Option<PathBuf>,
    alerts: Arc<RwLock<Vec<AlertItem>>>,
    watcher_state: Arc<RwLock<WatcherState>>,
    receipts_cache: Arc<RwLock<(i64, Value)>>,
}

#[derive(Clone, Serialize, Deserialize)]
struct PushSubKeys {
    p256dh: String,
    auth: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct PushSub {
    endpoint: String,
    keys: PushSubKeys,
}

fn load_push_subs() -> Vec<PushSub> {
    if let Ok(raw) = fs::read_to_string("/data/push_subs.json") {
        if let Ok(v) = serde_json::from_str::<Vec<PushSub>>(&raw) {
            return v;
        }
    }
    Vec::new()
}

fn save_push_subs(subs: &[PushSub]) {
    let _ = fs::create_dir_all("/data");
    if let Ok(s) = serde_json::to_string_pretty(subs) {
        let _ = fs::write("/data/push_subs.json", s);
    }
}

async fn send_web_push_all(title: &str, body: &str) {
    let pem_path = PathBuf::from("/data/vapid_private.pem");
    if !pem_path.exists() {
        return;
    }
    let pem_bytes = match fs::read(&pem_path) {
        Ok(b) => b,
        Err(_) => return,
    };
    let subs = load_push_subs();
    if subs.is_empty() {
        return;
    }
    let client = HyperWebPushClient::new();
    let payload = json!({ "title": title, "body": body }).to_string();
    let mut alive: Vec<PushSub> = Vec::new();

    for sub in subs {
        let info = SubscriptionInfo::new(&sub.endpoint, &sub.keys.p256dh, &sub.keys.auth);
        let sig_res = VapidSignatureBuilder::from_pem(Cursor::new(&pem_bytes), &info)
            .and_then(|mut b| {
                b.add_claim("sub", "mailto:studiojcozy@thaid.online");
                b.build()
            });
        let sig = match sig_res {
            Ok(s) => s,
            Err(_) => {
                alive.push(sub);
                continue;
            }
        };
        let mut mb = WebPushMessageBuilder::new(&info);
        mb.set_payload(ContentEncoding::Aes128Gcm, payload.as_bytes());
        mb.set_vapid_signature(sig);
        if let Ok(msg) = mb.build() {
            match client.send(msg).await {
                Ok(_) => alive.push(sub),
                Err(web_push::WebPushError::EndpointNotValid)
                | Err(web_push::WebPushError::EndpointNotFound) => {
                    // drop dead subscription
                }
                Err(_) => alive.push(sub),
            }
        } else {
            alive.push(sub);
        }
    }
    save_push_subs(&alive);
}

#[derive(Clone, Serialize, Deserialize, Default)]
struct WatcherState {
    last_sales: Option<i64>,
    last_reviews: Option<i64>,
    last_checked: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct AlertItem {
    time: String,
    kind: String, // "order" | "review" | "qc" | "system"
    title: String,
    body: String,
}

fn load_dotenv_if_present() {
    if let Ok(raw) = fs::read_to_string(".env") {
        for line in raw.lines() {
            let l = line.trim();
            if l.is_empty() || l.starts_with('#') {
                continue;
            }
            if let Some((k, v)) = l.split_once('=') {
                let k = k.trim();
                let v = v.trim().trim_matches('"');
                if env::var(k).is_err() && !v.is_empty() {
                    env::set_var(k, v);
                }
            }
        }
    }
}

fn load_config_from_env_or_local() -> (String, String, String, String, String, String, String, Option<PathBuf>) {
    load_dotenv_if_present();
    let mut api_key = env::var("ETSY_API_KEY").unwrap_or_default();
    let mut client_id = env::var("ETSY_CLIENT_ID").unwrap_or_default();
    let shop_id = env::var("ETSY_SHOP_ID").unwrap_or_else(|_| "58822269".to_string());
    let app_pin = env::var("APP_PIN").unwrap_or_else(|_| "2027".to_string());
    let ntfy_topic = env::var("NTFY_TOPIC").unwrap_or_default();
    let gas_url = env::var("GAS_BRIDGE_URL").unwrap_or_default();
    let gas_secret = env::var("GAS_BRIDGE_SECRET").unwrap_or_default();

    let local_path = PathBuf::from(r"C:\StudioJCozy\etsy_api_config.json");
    let mut found_local = None;
    if api_key.is_empty() && local_path.exists() {
        if let Ok(raw) = fs::read_to_string(&local_path) {
            if let Ok(v) = serde_json::from_str::<Value>(&raw) {
                let ks = v["keystring"].as_str().unwrap_or("");
                let ss = v["shared_secret"].as_str().unwrap_or("");
                api_key = v["api_key_header"]
                    .as_str()
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("{}:{}", ks, ss));
                client_id = ks.to_string();
                found_local = Some(local_path);
            }
        }
    }
    (api_key, client_id, shop_id, app_pin, ntfy_topic, gas_url, gas_secret, found_local)
}

fn bkk_now_str() -> String {
    let tz = FixedOffset::east_opt(7 * 3600).unwrap();
    Utc::now().with_timezone(&tz).format("%Y-%m-%d %H:%M:%S").to_string()
}

fn check_pin(headers: &HeaderMap, state: &AppState) -> Result<(), (StatusCode, Json<Value>)> {
    if state.app_pin.is_empty() {
        return Ok(());
    }
    let got = headers
        .get("x-app-pin")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if got == state.app_pin {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({"ok": false, "error": "PIN ไม่ถูกต้อง (กรุณาใส่ PIN 4 หลัก)"})),
        ))
    }
}

async fn etsy_public_get(state: &AppState, path: &str) -> Result<Value, String> {
    let url = format!("https://openapi.etsy.com/v3/application{}", path);
    let resp = state
        .http
        .get(&url)
        .header("x-api-key", &state.etsy_api_key)
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .map_err(|e| format!("Etsy network error: {}", e))?;
    let st = resp.status();
    let txt = resp.text().await.unwrap_or_default();
    if !st.is_success() {
        return Err(format!("Etsy HTTP {}: {}", st.as_u16(), &txt[..txt.len().min(200)]));
    }
    serde_json::from_str(&txt).map_err(|e| format!("JSON parse error: {}", e))
}

async fn push_ntfy(state: &AppState, title: &str, body: &str, priority: &str) {
    if state.ntfy_topic.is_empty() {
        return;
    }
    let url = format!("https://ntfy.sh/{}", state.ntfy_topic.trim());
    let _ = state
        .http
        .post(&url)
        .header("Title", title)
        .header("Priority", priority)
        .header("Tags", "moneybag,sparkles")
        .body(body.to_string())
        .timeout(Duration::from_secs(10))
        .send()
        .await;
}

async fn add_alert(state: &AppState, kind: &str, title: &str, body: &str, push: bool) {
    let item = AlertItem {
        time: bkk_now_str(),
        kind: kind.to_string(),
        title: title.to_string(),
        body: body.to_string(),
    };
    {
        let mut guard = state.alerts.write().await;
        guard.insert(0, item);
        if guard.len() > 50 {
            guard.truncate(50);
        }
    }
    if push {
        push_ntfy(state, title, body, "high").await;
        send_web_push_all(title, body).await;
    }
}

async fn background_order_review_watcher(state: AppState) {
    let mut interval = tokio::time::interval(Duration::from_secs(300)); // every 5 min
    loop {
        interval.tick().await;
        if state.etsy_api_key.is_empty() {
            continue;
        }
        if let Ok(sh) = etsy_public_get(&state, &format!("/shops/{}", state.etsy_shop_id)).await {
            let sales = sh["transaction_sold_count"].as_i64().unwrap_or(0);
            let revs = sh["review_count"].as_i64().unwrap_or(0);
            let avg = sh["review_average"].as_f64().unwrap_or(0.0);

            let mut ws = state.watcher_state.write().await;
            let prev_sales = ws.last_sales;
            let prev_revs = ws.last_reviews;
            ws.last_sales = Some(sales);
            ws.last_reviews = Some(revs);
            ws.last_checked = bkk_now_str();
            drop(ws);

            if let Some(ps) = prev_sales {
                if sales > ps {
                    let diff = sales - ps;
                    // Force fresh receipt fetch to include exact item title & real USD/THB!
                    {
                        let mut c = state.receipts_cache.write().await;
                        c.0 = 0;
                    }
                    let rec = fetch_real_receipts_cached(&state).await;
                    let (title, body) = if let Some(o) = rec["recent_orders"].as_array().and_then(|a| a.first()) {
                        let usd = o["amount_usd"].as_f64().unwrap_or(0.0);
                        let thb = o["amount_thb"].as_f64().unwrap_or(0.0).round() as i64;
                        let ctry = o["country"].as_str().unwrap_or("");
                        let item = o["items"].as_array().and_then(|a| a.first()).and_then(|x| x["title"].as_str()).unwrap_or("Digital Download");
                        (
                            format!("🎉 Cha-Ching! +${:.2} (฿{}) ออเดอร์ใหม่!", usd, thb),
                            format!("{} {} · รวม {} sales", item, if ctry.is_empty() { "".to_string() } else { format!("({})", ctry) }, sales),
                        )
                    } else {
                        (
                            format!("🎉 Cha-Ching! ออเดอร์ใหม่ (+{})!", diff),
                            format!("ยอดขายรวมขยับเป็น {} sales แล้วครับ!", sales),
                        )
                    };
                    add_alert(&state, "order", &title, &body, true).await;
                }
            }
            if let Some(pr) = prev_revs {
                if revs > pr {
                    add_alert(
                        &state,
                        "review",
                        &format!("⭐ รีวิวใหม่เข้า StudioJCozy! (เฉลี่ย {:.2}★)", avg),
                        &format!("ตอนนี้มีรีวิวรวม {} รีวิวแล้ว เปิดดูในแอพได้เลย!", revs),
                        true,
                    )
                    .await;
                }
            }
        }
    }
}

// ---------- Routes ----------

async fn serve_index() -> impl IntoResponse {
    match fs::read_to_string("static/index.html") {
        Ok(html) => (
            [("Cache-Control", "no-store, no-cache, must-revalidate")],
            Html(html),
        )
            .into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "static/index.html not found").into_response(),
    }
}

async fn api_health(State(state): State<AppState>) -> Json<Value> {
    let ws = state.watcher_state.read().await;
    Json(json!({
        "ok": true,
        "service": "StudioJCozy Command Center (Rust Cloud)",
        "shop_id": state.etsy_shop_id,
        "gas_bridge_connected": !state.gas_bridge_url.is_empty(),
        "receipts_gateway_connected": !state.etsy_receipts_url.is_empty(),
        "ntfy_enabled": !state.ntfy_topic.is_empty(),
        "last_checked": ws.last_checked,
        "time_bkk": bkk_now_str()
    }))
}

#[derive(Deserialize)]
struct PinReq {
    pin: String,
}

async fn api_verify_pin(State(state): State<AppState>, Json(req): Json<PinReq>) -> Json<Value> {
    let ok = state.app_pin.is_empty() || req.pin.trim() == state.app_pin;
    Json(json!({ "ok": ok }))
}

#[derive(Deserialize, Default)]
struct DashQuery {
    range: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
struct DailySnap {
    date: String,
    sales: i64,
    views: i64,
    favs: i64,
    active: i64,
}

fn load_daily_snaps() -> Vec<DailySnap> {
    let p = PathBuf::from("/data/daily_stats.json");
    if let Ok(raw) = fs::read_to_string(&p) {
        if let Ok(v) = serde_json::from_str::<Vec<DailySnap>>(&raw) {
            return v;
        }
    }
    Vec::new()
}

fn record_daily_snap(sales: i64, views: i64, favs: i64, active: i64) -> Vec<DailySnap> {
    let tz = FixedOffset::east_opt(7 * 3600).unwrap();
    let today = Utc::now().with_timezone(&tz).format("%Y-%m-%d").to_string();
    let mut snaps = load_daily_snaps();
    if let Some(last) = snaps.iter_mut().find(|s| s.date == today) {
        last.sales = sales;
        last.views = views;
        last.favs = favs;
        last.active = active;
    } else {
        snaps.push(DailySnap { date: today, sales, views, favs, active });
        if snaps.len() > 180 {
            let drain = snaps.len() - 180;
            snaps.drain(0..drain);
        }
    }
    let _ = fs::create_dir_all("/data");
    if let Ok(s) = serde_json::to_string_pretty(&snaps) {
        let _ = fs::write("/data/daily_stats.json", s);
    }
    snaps
}

async fn fetch_real_receipts_cached(state: &AppState) -> Value {
    if state.etsy_receipts_url.is_empty() {
        return json!({"ok": false, "reason": "not_configured"});
    }
    let now = Utc::now().timestamp();
    {
        let guard = state.receipts_cache.read().await;
        if now - guard.0 < 300 && guard.1["ok"].as_bool() == Some(true) {
            return guard.1.clone();
        }
    }
    let payload = json!({
        "secret": state.gas_bridge_secret,
        "action": "get_receipts"
    });
    match state
        .http
        .post(&state.etsy_receipts_url)
        .json(&payload)
        .timeout(Duration::from_secs(25))
        .send()
        .await
    {
        Ok(resp) => {
            let txt = resp.text().await.unwrap_or_default();
            if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                if v["ok"].as_bool() == Some(true) {
                    let mut guard = state.receipts_cache.write().await;
                    *guard = (now, v.clone());
                    return v;
                }
                return v;
            }
            json!({"ok": false, "error": "Invalid JSON from receipts gateway"})
        }
        Err(e) => {
            let guard = state.receipts_cache.read().await;
            if guard.1["ok"].as_bool() == Some(true) {
                return guard.1.clone();
            }
            json!({"ok": false, "error": format!("Receipts network error: {}", e)})
        }
    }
}

async fn api_dashboard(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<DashQuery>,
) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    let shop_res = etsy_public_get(&state, &format!("/shops/{}", state.etsy_shop_id)).await;
    let act_res = etsy_public_get(
        &state,
        &format!("/shops/{}/listings/active?limit=100", state.etsy_shop_id),
    )
    .await;
    let rev_res = etsy_public_get(
        &state,
        &format!("/shops/{}/reviews?limit=10", state.etsy_shop_id),
    )
    .await;

    let sh = match shop_res {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "error": e}))).into_response(),
    };
    let listings = act_res
        .ok()
        .and_then(|v| v["results"].as_array().cloned())
        .unwrap_or_default();
    let reviews = rev_res
        .ok()
        .and_then(|v| v["results"].as_array().cloned())
        .unwrap_or_default();

    let mut total_views: i64 = 0;
    let mut total_favs: i64 = 0;
    let mut prices: Vec<f64> = Vec::new();
    let mut top_listings: Vec<Value> = Vec::new();

    for x in &listings {
        let vw = x["views"].as_i64().unwrap_or(0);
        let fv = x["num_favorers"].as_i64().unwrap_or(0);
        total_views += vw;
        total_favs += fv;
        let amt = x["price"]["amount"].as_f64().unwrap_or(0.0);
        let div = x["price"]["divisor"].as_f64().unwrap_or(100.0).max(1.0);
        let p = (amt / div * 100.0).round() / 100.0;
        if p > 0.0 {
            prices.push(p);
        }
        top_listings.push(json!({
            "listing_id": x["listing_id"],
            "title": x["title"].as_str().unwrap_or(""),
            "url": x["url"].as_str().unwrap_or(""),
            "views": vw,
            "favs": fv,
            "price": p,
            "taxonomy_id": x["taxonomy_id"]
        }));
    }
    top_listings.sort_by(|a, b| {
        b["views"]
            .as_i64()
            .unwrap_or(0)
            .cmp(&a["views"].as_i64().unwrap_or(0))
    });
    top_listings.truncate(15);

    prices.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let med_price = if prices.is_empty() {
        3.99
    } else {
        prices[prices.len() / 2]
    };
    let total_sales = sh["transaction_sold_count"].as_i64().unwrap_or(0);
    // Estimate net revenue after 70% off sale (~30% of list price)
    let est_net_usd = ((total_sales as f64) * med_price * 0.30 * 100.0).round() / 100.0;
    let est_net_thb = (est_net_usd * 34.0).round();

    let clean_reviews: Vec<Value> = reviews
        .iter()
        .map(|r| {
            let ts = r["created_timestamp"].as_i64().unwrap_or(0);
            let dt = DateTime::from_timestamp(ts, 0)
                .map(|d| d.format("%Y-%m-%d").to_string())
                .unwrap_or_default();
            json!({
                "rating": r["rating"].as_i64().unwrap_or(5),
                "review": r["review"].as_str().unwrap_or(""),
                "listing_id": r["listing_id"],
                "date": dt
            })
        })
        .collect();

    let alerts = state.alerts.read().await.clone();
    let active_cnt = sh["listing_active_count"].as_i64().unwrap_or(listings.len() as i64);
    let snaps = record_daily_snap(total_sales, total_views, total_favs, active_cnt);
    let range = q.range.as_deref().unwrap_or("all");
    let lookback_days: usize = match range {
        "today" => 1,
        "7d" => 7,
        "30d" => 30,
        _ => 0,
    };
    let (sales_delta, views_delta, favs_delta) = if lookback_days > 0 && snaps.len() > 1 {
        let base_idx = snaps.len().saturating_sub(lookback_days + 1);
        let base = &snaps[base_idx];
        (
            (total_sales - base.sales).max(0),
            (total_views - base.views).max(0),
            (total_favs - base.favs).max(0),
        )
    } else {
        (0, 0, 0)
    };
    let p_net_usd = ((sales_delta as f64) * med_price * 0.30 * 100.0).round() / 100.0;
    let p_net_thb = (p_net_usd * 34.0).round();
    let receipts = fetch_real_receipts_cached(&state).await;

    Json(json!({
        "ok": true,
        "receipts": receipts,
        "shop": {
            "name": sh["shop_name"].as_str().unwrap_or("StudioJCozy"),
            "url": sh["url"].as_str().unwrap_or("https://www.etsy.com/shop/StudioJCozy"),
            "sales": total_sales,
            "active_listings": active_cnt,
            "total_views": total_views,
            "total_favs": total_favs,
            "rating": sh["review_average"].as_f64().unwrap_or(5.0),
            "review_count": sh["review_count"].as_i64().unwrap_or(0),
            "est_net_usd": est_net_usd,
            "est_net_thb": est_net_thb
        },
        "period": {
            "range": range,
            "sales_delta": sales_delta,
            "views_delta": views_delta,
            "favs_delta": favs_delta,
            "est_net_usd": p_net_usd,
            "est_net_thb": p_net_thb,
            "days_tracked": snaps.len()
        },
        "top_listings": top_listings,
        "reviews": clean_reviews,
        "alerts": alerts,
        "updated_at": bkk_now_str()
    }))
    .into_response()
}

// ---------- Keyword Scanner + Shop X-Ray ----------

fn score_keyword(comp: i64, max_fav: i64, max_views: i64, med_price: f64) -> (i64, &'static str) {
    if comp <= 0 {
        return (0, "NO DATA");
    }
    let demand = ((max_views.max(1) as f64 + 1.0).log10() * 18.0)
        + ((max_fav.max(1) as f64 + 1.0).log10() * 22.0);
    let price_bonus = (med_price * 1.1).min(14.0);
    let mult = if comp <= 15 {
        1.25
    } else if comp <= 40 {
        1.12
    } else if comp <= 100 {
        0.96
    } else if comp <= 200 {
        0.82
    } else if comp <= 500 {
        0.52
    } else {
        0.25
    };
    let score = ((demand + price_bonus) * mult).round().clamp(1.0, 100.0) as i64;
    let tier = if comp > 500 {
        "CROWDED"
    } else if comp <= 30 && (max_fav >= 15 || max_views >= 500) {
        "BLUE OCEAN"
    } else if score >= 68 && comp <= 150 {
        "GOLDEN"
    } else if score >= 48 && comp <= 300 {
        "GOOD"
    } else {
        "CROWDED"
    };
    (score, tier)
}

async fn scan_one_keyword(state: &AppState, kw: &str) -> Option<Value> {
    let q = urlencoding::encode(kw.trim());
    let d = etsy_public_get(state, &format!("/listings/active?keywords={}&limit=20&sort_on=score", q))
        .await
        .ok()?;
    let comp = d["count"].as_i64().unwrap_or(0);
    let res = d["results"].as_array().cloned().unwrap_or_default();
    let sample_count = res.len() as i64;
    let digs: Vec<&Value> = res
        .iter()
        .filter(|x| x["listing_type"].as_str() == Some("download"))
        .collect();
    let digital_count = digs.len() as i64;
    let digital_ratio = if sample_count > 0 {
        ((digital_count as f64 / sample_count as f64) * 100.0).round() as i64
    } else {
        0
    };
    let max_fav = digs.iter().map(|x| x["num_favorers"].as_i64().unwrap_or(0)).max().unwrap_or(0);
    let max_views = digs.iter().map(|x| x["views"].as_i64().unwrap_or(0)).max().unwrap_or(0);
    let mut prices: Vec<f64> = digs
        .iter()
        .filter_map(|x| {
            let a = x["price"]["amount"].as_f64()?;
            let dv = x["price"]["divisor"].as_f64()?;
            if dv > 0.0 { Some((a / dv * 100.0).round() / 100.0) } else { None }
        })
        .collect();
    prices.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let med_price = if prices.is_empty() { 0.0 } else { prices[prices.len() / 2] };
    let is_digital_gold = digital_ratio >= 60 && max_views >= 300 && max_fav >= 15;
    let dcr = if comp > 0 {
        ((max_views as f64 / comp as f64) * 10.0).round() / 10.0
    } else {
        0.0
    };
    let (score, tier) = if !is_digital_gold {
        (0, "PHYSICAL_TRAP")
    } else if dcr >= 50.0 {
        (score_keyword(comp, max_fav, max_views, med_price).0, "SUPER GOLD")
    } else if dcr >= 15.0 {
        (score_keyword(comp, max_fav, max_views, med_price).0, "GOOD")
    } else if dcr >= 5.0 {
        (score_keyword(comp, max_fav, max_views, med_price).0, "FAIR")
    } else {
        (score_keyword(comp, max_fav, max_views, med_price).0, "SKIP")
    };
    Some(json!({
        "keyword": kw.trim(),
        "comp": comp,
        "max_fav": max_fav,
        "max_views": max_views,
        "med_price": med_price,
        "digital_ratio": digital_ratio,
        "digital_count": digital_count,
        "sample_count": sample_count,
        "is_digital_gold": is_digital_gold,
        "dcr": dcr,
        "score": score,
        "tier": tier
    }))
}

#[derive(Deserialize)]
struct ScanKwReq {
    keywords: Vec<String>,
}

async fn api_scan_keywords(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ScanKwReq>,
) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    let mut rows = Vec::new();
    for kw in req.keywords.into_iter().take(25) {
        if kw.trim().is_empty() {
            continue;
        }
        if let Some(r) = scan_one_keyword(&state, &kw).await {
            rows.push(r);
        }
    }
    rows.sort_by(|a, b| {
        let ag = a["is_digital_gold"].as_bool().unwrap_or(false);
        let bg = b["is_digital_gold"].as_bool().unwrap_or(false);
        bg.cmp(&ag).then_with(|| {
            let ad = a["dcr"].as_f64().unwrap_or(0.0);
            let bd = b["dcr"].as_f64().unwrap_or(0.0);
            bd.partial_cmp(&ad).unwrap_or(std::cmp::Ordering::Equal)
        })
    });
    Json(json!({"ok": true, "results": rows})).into_response()
}

#[derive(Deserialize)]
struct ShopReq {
    shop: String,
    #[serde(default = "default_limit")]
    max_keywords: usize,
}
fn default_limit() -> usize { 12 }

async fn api_analyze_shop(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ShopReq>,
) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    let re_shop = Regex::new(r"(?i)etsy\.com/(?:[a-z]{2}/)?shop/([A-Za-z0-9_-]+)").unwrap();
    let sname = if let Some(cap) = re_shop.captures(&req.shop) {
        cap[1].to_string()
    } else {
        req.shop.trim().trim_matches('/').to_string()
    };
    let sdata = match etsy_public_get(&state, &format!("/shops?shop_name={}", urlencoding::encode(&sname))).await {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "error": e}))).into_response(),
    };
    let sh = match sdata["results"].as_array().and_then(|a| a.first()) {
        Some(v) => v.clone(),
        None => return (StatusCode::NOT_FOUND, Json(json!({"ok": false, "error": format!("ไม่พบร้าน {}", sname)}))).into_response(),
    };
    let sid = sh["shop_id"].as_i64().unwrap_or(0);
    let now_ts = Utc::now().timestamp();
    let created = sh["create_date"].as_i64().unwrap_or(now_ts);
    let age_days = ((now_ts - created) / 86400).max(1);
    let sales = sh["transaction_sold_count"].as_i64().unwrap_or(0);
    let spd = ((sales as f64 / age_days as f64) * 100.0).round() / 100.0;

    let ldata = etsy_public_get(&state, &format!("/shops/{}/listings/active?limit=50&sort_on=score", sid))
        .await
        .unwrap_or(json!({}));
    let mut listings = ldata["results"].as_array().cloned().unwrap_or_default();
    listings.sort_by(|a, b| b["num_favorers"].as_i64().unwrap_or(0).cmp(&a["num_favorers"].as_i64().unwrap_or(0)));

    // Extract specific long-tail candidates (brand+number+product intent)
    let re_brand = Regex::new(r"(?i)\b((?:ohuhu|guangna|languo|arrtx|caliart|copic|posca|tombow|prismacolor|polychromos|crayola|derwent|holbein|miyuki|dmc)(?:\s+(?:honolulu|oahu|oros|delica|floss|sketch))?(?:\s+\d{2,3})?)\b").unwrap();
    let intents = [
        "color wheel", "blending chart", "bag map", "cap labels", "marker labels",
        "match finder", "tab fan", "texture", "hair coloring", "blending workbook",
        "swatch cards", "swatch chart", "color chart", "bead color chart",
    ];
    let mut cands: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for item in listings.iter().take(25) {
        let title = item["title"].as_str().unwrap_or("").to_lowercase();
        if let Some(m) = re_brand.find(&title) {
            let bm = m.as_str().trim();
            for intent in &intents {
                if title.contains(intent) {
                    let combo = format!("{} {}", bm, intent);
                    if seen.insert(combo.clone()) {
                        cands.push(combo);
                    }
                }
            }
        }
    }
    // Fallback for ANY Etsy category (Planners, Spreadsheets, Weddings, SVG, etc.): extract top recurring multi-word tags!
    if cands.len() < 8 {
        let mut tag_freq: HashMap<String, usize> = HashMap::new();
        for item in listings.iter().take(30) {
            if let Some(arr) = item["tags"].as_array() {
                for t in arr {
                    let s = t.as_str().unwrap_or("").trim().to_lowercase();
                    if s.split_whitespace().count() >= 2 && s.len() >= 6 {
                        *tag_freq.entry(s).or_insert(0) += 1;
                    }
                }
            }
        }
        let mut tf_vec: Vec<(String, usize)> = tag_freq.into_iter().collect();
        tf_vec.sort_by(|a, b| b.1.cmp(&a.1));
        for (tag, _) in tf_vec {
            if seen.insert(tag.clone()) {
                cands.push(tag);
            }
            if cands.len() >= req.max_keywords.clamp(8, 15) {
                break;
            }
        }
    }
    cands.truncate(req.max_keywords.clamp(5, 15));

    let mut golden = Vec::new();
    for kw in cands {
        if let Some(r) = scan_one_keyword(&state, &kw).await {
            if r["comp"].as_i64().unwrap_or(0) > 0 {
                golden.push(r);
            }
        }
    }
    golden.sort_by(|a, b| {
        let ag = a["is_digital_gold"].as_bool().unwrap_or(false);
        let bg = b["is_digital_gold"].as_bool().unwrap_or(false);
        bg.cmp(&ag).then_with(|| {
            let ad = a["dcr"].as_f64().unwrap_or(0.0);
            let bd = b["dcr"].as_f64().unwrap_or(0.0);
            bd.partial_cmp(&ad).unwrap_or(std::cmp::Ordering::Equal)
        })
    });

    let top_listings: Vec<Value> = listings
        .iter()
        .take(5)
        .map(|x| {
            let amt = x["price"]["amount"].as_f64().unwrap_or(0.0);
            let div = x["price"]["divisor"].as_f64().unwrap_or(100.0).max(1.0);
            json!({
                "title": x["title"].as_str().unwrap_or(""),
                "url": x["url"].as_str().unwrap_or(""),
                "views": x["views"].as_i64().unwrap_or(0),
                "favs": x["num_favorers"].as_i64().unwrap_or(0),
                "price": ((amt / div) * 100.0).round() / 100.0
            })
        })
        .collect();

    let mut all_prices: Vec<f64> = listings
        .iter()
        .filter_map(|x| {
            let amt = x["price"]["amount"].as_f64()?;
            let div = x["price"]["divisor"].as_f64()?;
            if div > 0.0 { Some(((amt / div) * 100.0).round() / 100.0) } else { None }
        })
        .collect();
    all_prices.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let med_price = if all_prices.is_empty() { 4.99 } else { all_prices[all_prices.len() / 2] };
    let age_months = ((age_days as f64 / 30.44) * 10.0).round() / 10.0;
    let spm = ((sales as f64 / (age_days as f64 / 30.44).max(0.1)) * 10.0).round() / 10.0;
    // Realistic Etsy revenue estimate (60% of list price to account for typical 40% promo discounts)
    let est_total_usd = ((sales as f64) * med_price * 0.60 * 100.0).round() / 100.0;
    let est_total_thb = (est_total_usd * 34.0).round();
    let est_month_usd = (spm * med_price * 0.60 * 100.0).round() / 100.0;
    let est_month_thb = (est_month_usd * 34.0).round();

    Json(json!({
        "ok": true,
        "top_listings": top_listings,
        "shop": {
            "name": sh["shop_name"],
            "url": sh["url"],
            "age_days": age_days,
            "age_months": age_months,
            "sales": sales,
            "sales_per_day": spd,
            "sales_per_month": spm,
            "med_price": med_price,
            "est_month_usd": est_month_usd,
            "est_month_thb": est_month_thb,
            "est_total_usd": est_total_usd,
            "est_total_thb": est_total_thb,
            "active_listings": sh["listing_active_count"],
            "rating": sh["review_average"],
            "review_count": sh["review_count"]
        },
        "golden_keywords": golden
    }))
    .into_response()
}

// ---------- Google Apps Script Cloud Bridge Proxy (Queue + Drive QC + Approve) ----------

async fn call_gas_bridge(state: &AppState, action: &str, payload: Value) -> Result<Value, String> {
    if state.gas_bridge_url.is_empty() {
        return Err("ยังไม่ได้ตั้งค่า GAS_BRIDGE_URL (กรุณา Deploy gas_bridge/Code.gs บน Apps Script แล้วใส่ URL ใน Env)".to_string());
    }
    let body = json!({
        "secret": state.gas_bridge_secret,
        "action": action,
        "payload": payload
    });
    let resp = state
        .http
        .post(&state.gas_bridge_url)
        .json(&body)
        .timeout(Duration::from_secs(60))
        .send()
        .await
        .map_err(|e| format!("GAS Bridge error: {}", e))?;
    let txt = resp.text().await.unwrap_or_default();
    serde_json::from_str(&txt).map_err(|e| format!("GAS Bridge invalid JSON: {} | {}", e, &txt[..txt.len().min(200)]))
}

async fn api_queue_list(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    match call_gas_bridge(&state, "list_queue", json!({})).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => {
            // Friendly fallback: read local factory_queue_seed.csv if running on PC without GAS_BRIDGE_URL
            let seed = PathBuf::from(r"C:\StudioJCozy\factory_queue_seed.csv");
            if seed.exists() {
                let raw = fs::read_to_string(&seed).unwrap_or_default();
                let mut rows = Vec::new();
                for line in raw.lines().skip(1) {
                    let cols: Vec<&str> = line.split(',').collect();
                    if cols.len() >= 8 {
                        rows.push(json!({
                            "job_id": cols[0],
                            "keyword": cols[1],
                            "brand": cols[2],
                            "target_price": cols[5],
                            "status": cols[7],
                            "drive_url": cols.get(8).unwrap_or(&""),
                            "etsy_url": cols.get(9).unwrap_or(&""),
                            "notes": cols.get(10).unwrap_or(&"")
                        }));
                    }
                }
                return Json(json!({"ok": true, "source": "local_csv_preview", "warning": e, "jobs": rows})).into_response();
            }
            (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"ok": false, "error": e}))).into_response()
        }
    }
}

async fn api_queue_add(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    match call_gas_bridge(&state, "add_queue", payload).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "error": e}))).into_response(),
    }
}

#[derive(Deserialize)]
struct InspectQuery {
    job_id: String,
    folder_id: String,
}

async fn api_qc_inspect(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<InspectQuery>,
) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    match call_gas_bridge(
        &state,
        "inspect_drive_folder",
        json!({"job_id": q.job_id, "folder_id": q.folder_id}),
    )
    .await
    {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "error": e}))).into_response(),
    }
}

async fn api_qc_approve(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    // Triggers Cloud Apps Script / Etsy API Draft Upload + Schedule next 6/day slot
    match call_gas_bridge(&state, "approve_and_schedule", payload).await {
        Ok(v) => {
            if v["ok"].as_bool().unwrap_or(false) {
                let jid = v["job_id"].as_str().unwrap_or("");
                let sched = v["publish_at"].as_str().unwrap_or("");
                add_alert(
                    &state,
                    "qc",
                    &format!("✅ อนุมัติ {} ตั้งเวลาขายแล้ว!", jid),
                    &format!("ตั้งคิวปล่อยขายอัตโนมัติ: {}", sched),
                    false,
                )
                .await;
            }
            Json(v).into_response()
        }
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "error": e}))).into_response(),
    }
}

async fn api_qc_reject(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    match call_gas_bridge(&state, "reject_job", payload).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "error": e}))).into_response(),
    }
}

#[derive(Deserialize)]
struct DiscoverReq {
    category: String,
    #[serde(default = "default_max_age")]
    max_age_months: f64,
}
fn default_max_age() -> f64 { 24.0 }

fn category_seed_queries(cat: &str) -> Vec<&'static str> {
    match cat {
        "art_coloring" => vec!["swatch chart printable", "cozy coloring printable", "alcohol marker guide"],
        "spreadsheets" => vec!["budget spreadsheet google sheets", "small business bookkeeping spreadsheet", "excel tracker template"],
        "planners" => vec!["digital planner printable", "bullet journal bundle printable", "habit tracker pdf"],
        "weddings" => vec!["wedding invitation template", "wedding budget spreadsheet", "wedding welcome sign printable"],
        "paper_party" => vec!["birthday invitation printable", "baby shower games printable", "party favor tag printable"],
        "craft_svg" => vec!["svg bundle cricut", "png sublimation design", "embroidery pattern pdf"],
        "home_living" => vec!["printable wall art", "cleaning checklist printable", "meal planner printable"],
        "kids_baby" => vec!["kids activity printable", "flashcards printable pdf", "chore chart printable"],
        "pet_supplies" => vec!["dog care planner printable", "pet tracker printable", "custom pet portrait digital"],
        "books_study" => vec!["reading journal printable", "study planner printable", "book tracker pdf"],
        "electronics" => vec!["notion template aesthetic", "ipad wallpaper aesthetic", "app icons aesthetic"],
        "clothing_patterns" => vec!["sewing pattern pdf", "crochet pattern pdf", "tshirt png design"],
        "toys_games" => vec!["printable trivia game", "bingo game printable", "escape room printable"],
        "bath_beauty" => vec!["salon bookkeeping spreadsheet", "beauty price list template", "skincare tracker printable"],
        "jewelry_beads" => vec!["miyuki bead pattern", "beading loom pattern pdf", "jewelry inventory spreadsheet"],
        _ => vec!["printable pdf digital download", "google sheets template", "swatch chart printable"],
    }
}

async fn api_discover_shops(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<DiscoverReq>,
) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    let queries = category_seed_queries(req.category.trim());
    let mut shop_ids: Vec<i64> = Vec::new();
    let mut seen: HashSet<i64> = HashSet::new();

    for q in queries {
        let enc = urlencoding::encode(q);
        if let Ok(d) = etsy_public_get(
            &state,
            &format!("/listings/active?keywords={}&limit=35&sort_on=score", enc),
        )
        .await
        {
            if let Some(arr) = d["results"].as_array() {
                for x in arr {
                    if x["listing_type"].as_str() != Some("download") {
                        continue;
                    }
                    if let Some(sid) = x["shop_id"].as_i64() {
                        if sid != 58822269 && seen.insert(sid) {
                            shop_ids.push(sid);
                        }
                    }
                }
            }
        }
    }

    let now_ts = Utc::now().timestamp();
    let max_days = (req.max_age_months.max(1.0) * 30.44).round() as i64;
    let mut found: Vec<Value> = Vec::new();

    for sid in shop_ids.into_iter().take(40) {
        if let Ok(sh) = etsy_public_get(&state, &format!("/shops/{}", sid)).await {
            let c_ts = sh["create_date"].as_i64().unwrap_or(0);
            if c_ts <= 0 {
                continue;
            }
            let days = ((now_ts - c_ts) / 86400).max(1);
            let sales = sh["transaction_sold_count"].as_i64().unwrap_or(0);
            let active = sh["listing_active_count"].as_i64().unwrap_or(0);
            if days <= max_days && sales >= 15 && active > 0 {
                let months = ((days as f64 / 30.44) * 10.0).round() / 10.0;
                let spd = ((sales as f64 / days as f64) * 100.0).round() / 100.0;
                let spm = (sales as f64 / (days as f64 / 30.44)).round() as i64;
                found.push(json!({
                    "shop_id": sid,
                    "name": sh["shop_name"].as_str().unwrap_or(""),
                    "url": sh["url"].as_str().unwrap_or(""),
                    "title": sh["title"].as_str().unwrap_or(""),
                    "age_months": months,
                    "age_days": days,
                    "sales": sales,
                    "sales_per_day": spd,
                    "sales_per_month": spm,
                    "active_listings": active,
                    "rating": ((sh["review_average"].as_f64().unwrap_or(0.0)) * 100.0).round() / 100.0,
                    "review_count": sh["review_count"].as_i64().unwrap_or(0)
                }));
            }
        }
    }

    found.sort_by(|a, b| {
        let sa = a["sales_per_day"].as_f64().unwrap_or(0.0);
        let sb = b["sales_per_day"].as_f64().unwrap_or(0.0);
        sb.partial_cmp(&sa).unwrap_or(std::cmp::Ordering::Equal)
    });
    found.truncate(5);

    Json(json!({
        "ok": true,
        "category": req.category,
        "max_age_months": req.max_age_months,
        "shops": found
    }))
    .into_response()
}

async fn api_vapid_public_key(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    Json(json!({
        "ok": !state.vapid_public_key.is_empty(),
        "public_key": state.vapid_public_key,
        "subs_count": load_push_subs().len()
    }))
    .into_response()
}

async fn api_push_subscribe(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(sub): Json<PushSub>,
) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    let mut subs = load_push_subs();
    subs.retain(|s| s.endpoint != sub.endpoint);
    subs.push(sub);
    save_push_subs(&subs);
    Json(json!({ "ok": true, "subs_count": subs.len() })).into_response()
}

#[derive(Deserialize)]
struct ShopRevReq {
    shop: String,
}

async fn api_shop_reviews(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ShopRevReq>,
) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    let re_shop = Regex::new(r"(?i)etsy\.com/(?:[a-z]{2}/)?shop/([A-Za-z0-9_-]+)").unwrap();
    let sname = if let Some(cap) = re_shop.captures(&req.shop) {
        cap[1].to_string()
    } else {
        req.shop.trim().to_string()
    };
    let sdata = match etsy_public_get(&state, &format!("/shops?shop_name={}", urlencoding::encode(&sname))).await {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "error": e}))).into_response(),
    };
    let sid = match sdata["results"].as_array().and_then(|a| a.first()).and_then(|s| s["shop_id"].as_i64()) {
        Some(id) => id,
        None => return Json(json!({"ok": false, "error": "ไม่พบร้านค้านี้"})).into_response(),
    };
    let rdata = etsy_public_get(&state, &format!("/shops/{}/reviews?limit=60", sid)).await.unwrap_or(json!({}));
    let all = rdata["results"].as_array().cloned().unwrap_or_default();
    let mut pains: Vec<Value> = Vec::new();
    for r in &all {
        let rating = r["rating"].as_i64().unwrap_or(5);
        let txt = r["review"].as_str().unwrap_or("").trim();
        if rating <= 4 && !txt.is_empty() {
            let ts = r["created_timestamp"].as_i64().unwrap_or(0);
            let dt = DateTime::from_timestamp(ts, 0).map(|d| d.format("%Y-%m-%d").to_string()).unwrap_or_default();
            pains.push(json!({ "rating": rating, "date": dt, "review": txt }));
        }
    }
    pains.truncate(20);
    Json(json!({ "ok": true, "shop": sname, "total_scanned": all.len(), "pains": pains })).into_response()
}

async fn api_test_notify(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(e) = check_pin(&headers, &state) {
        return e.into_response();
    }
    add_alert(
        &state,
        "system",
        "🎉 Cha-Ching! ทดสอบแจ้งเตือน StudioJCozy",
        "ระบบแจ้งเตือนออเดอร์ + เสียง Cha-Ching ทำงานบนเครื่องนี้ 100% ครับ!",
        true,
    )
    .await;
    Json(json!({"ok": true, "web_push_subs": load_push_subs().len(), "ntfy_enabled": !state.ntfy_topic.is_empty()})).into_response()
}

#[tokio::main]
async fn main() {
    let (api_key, client_id, shop_id, app_pin, ntfy_topic, gas_url, gas_secret, local_cfg) =
        load_config_from_env_or_local();
    let etsy_receipts_url = env::var("ETSY_RECEIPTS_URL").unwrap_or_default();
    let vapid_public_key = env::var("VAPID_PUBLIC_KEY").unwrap_or_default();

    let state = AppState {
        http: Client::builder()
            .user_agent("StudioJCozy-CommandCenter/0.1")
            .build()
            .unwrap(),
        etsy_api_key: api_key,
        etsy_client_id: client_id,
        etsy_shop_id: shop_id,
        app_pin,
        ntfy_topic,
        gas_bridge_url: gas_url,
        gas_bridge_secret: gas_secret,
        etsy_receipts_url,
        vapid_public_key,
        local_cfg_path: local_cfg,
        alerts: Arc::new(RwLock::new(Vec::new())),
        watcher_state: Arc::new(RwLock::new(WatcherState::default())),
        receipts_cache: Arc::new(RwLock::new((0, json!({"ok": false})))),
    };

    // Start 24/7 background Etsy Order & Review watcher
    tokio::spawn(background_order_review_watcher(state.clone()));

    let app = Router::new()
        .route("/", get(serve_index))
        .route("/api/health", get(api_health))
        .route("/api/verify_pin", post(api_verify_pin))
        .route("/api/dashboard", get(api_dashboard))
        .route("/api/scan_keywords", post(api_scan_keywords))
        .route("/api/analyze_shop", post(api_analyze_shop))
        .route("/api/discover_shops", post(api_discover_shops))
        .route("/api/shop_reviews", post(api_shop_reviews))
        .route("/api/push/vapid_public_key", get(api_vapid_public_key))
        .route("/api/push/subscribe", post(api_push_subscribe))
        .route("/api/queue", get(api_queue_list))
        .route("/api/queue/add", post(api_queue_add))
        .route("/api/qc/inspect", get(api_qc_inspect))
        .route("/api/qc/approve", post(api_qc_approve))
        .route("/api/qc/reject", post(api_qc_reject))
        .route("/api/test_notify", post(api_test_notify))
        .nest_service("/static", ServeDir::new("static"))
        .fallback_service(ServeDir::new("static"))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let port: u16 = env::var("PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8888);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    println!("StudioJCozy Command Center (Rust) listening on http://0.0.0.0:{}", port);
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
