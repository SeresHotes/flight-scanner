//! Отдельный сервис динамики цен: `flights-dynamics` слушает HOST:PORT (по умолчанию
//! 0.0.0.0:8002) и отдаёт только `/api/dynamics`, `/api/airports` и `/api/health`.
//!
//! Склада билетов, джоб и коллектора у него нет: история читается из озера напрямую
//! (S3_* или LAKE_LOCAL_ROOT, `lakesync::lake_from_env`), справочники — CITY_NAMES_PATH
//! (core/city_names.json), GEO_PATH (core/geo.json: аэропорт → город),
//! AIRPORT_NETWORK_PATH (core/airport_network.json; без файла автокомплит — по городам).
//! Планировщику (тяжёлому, с 10 ГБ склада) он не мешает и без него работает.

use flights_planner::api::dynamics_router;
use flights_planner::{lakesync, nearby, segments};

fn main() {
    segments::city_names();
    nearby::geo();
    match lakesync::lake_from_env() {
        Some(_) => println!("[startup] озеро подключено"),
        None => println!("[startup] озеро не задано (нет S3_* / LAKE_LOCAL_ROOT) — истории цен не будет"),
    }
    let host = std::env::var("HOST").unwrap_or_else(|_| "0.0.0.0".into());
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8002);
    let rt = tokio::runtime::Runtime::new().expect("tokio");
    rt.block_on(async move {
        let listener = tokio::net::TcpListener::bind((host.as_str(), port)).await.expect("bind");
        println!("[startup] динамика: слушаю {host}:{port}");
        axum::serve(listener, dynamics_router()).await.expect("serve");
    });
}
