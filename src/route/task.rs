use std::collections::HashMap;

use crate::AppState;
use crate::common::req::Pagination;
use crate::common::res::{R, RP};
use crate::model::task::Task;
use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::{Router, extract::Json, routing::get};
use serde_json::Value;
use tokio::sync::Mutex;
use tracing::{info, warn};

pub fn router() -> Router<AppState> {
    Router::new().route("/", get(page).post(sou).delete(del))
}

use std::sync::LazyLock;

static TASKS: LazyLock<Mutex<HashMap<u64, Task>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

async fn page(State(_state): State<AppState>, Query(q): Query<Pagination>) -> impl IntoResponse {
    let tasks = TASKS.lock().await;
    let name = q.get_filter("name");
    let tasks: Vec<Task> = tasks
        .values()
        .filter(|t| match name {
            Some(n) if !n.is_empty() => t.app_name.contains(n) || t.task_name.contains(n),
            _ => true,
        })
        .cloned()
        .collect();

    let total = tasks.len();
    let start = q.offset();
    let end = (start + q.limit).min(total);
    let page_tasks = tasks[start..end].to_vec();
    RP::ok(total as u64, page_tasks)
}
async fn sou(State(mut state): State<AppState>, Json(mut m): Json<Task>) -> R<Value> {
    let mut tasks = TASKS.lock().await;
    let mut add_job = true;
    if m.id.is_some() {
        let old_m = tasks
            .get(&m.id.unwrap())
            .ok_or_else(|| R::<Value>::err_msg(format!("任务ID {} 不存在", m.id.unwrap())))
            .unwrap()
            .clone();
        if m.cron == old_m.cron {
            add_job = false;
        } else {
            let _ = state.task.remove(old_m.cron_id.unwrap());
        }
    } else {
        let next_id = tasks.keys().max().map_or(1, |&last_id| last_id + 1);
        m.id = Some(next_id);
    }

    let mut task = m.clone();
    if add_job {
        match state.task.add(m.cron.clone().as_str(), move || {
            let http = state.http.clone();
            let m = m.clone();
            tokio::spawn(async move {
                match http.get(&m.url).send().await {
                    Ok(res) => {
                        info!(
                            "任务执行成功 - task_id:{:?} req url:{:?} status:{:?} res:{:?}",
                            m.id.unwrap(),
                            m.url,
                            res.status().as_u16(),
                            res.text().await.unwrap()
                        );
                    }
                    Err(e) => {
                        warn!("任务执行失败: {}", e);
                    }
                };
            });
        }) {
            Ok(cron_id) => {
                task.cron_id = Some(cron_id);
            }
            Err(e) => return R::err_msg(format!("添加任务失败: {}", e)),
        }
    }
    tasks.insert(task.id.unwrap(), task);
    R::ok()
}

async fn del(State(mut state): State<AppState>, Json(ids): Json<Vec<u64>>) -> R<Value> {
    let mut tasks = TASKS.lock().await;
    let mut error_ids = Vec::new();
    let mut success_count = 0;

    for id in ids {
        if let Some(task) = tasks.get(&id) {
            match state.task.remove(task.cron_id.unwrap()) {
                Ok(_) => {
                    tasks.remove(&id);
                    success_count += 1;
                }
                Err(_) => error_ids.push(id),
            }
        } else {
            error_ids.push(id);
        }
    }

    if error_ids.is_empty() {
        R::ok()
    } else {
        R::ok_msg(format!(
            "成功删除{}个任务，以下ID删除失败: {:?}",
            success_count, error_ids
        ))
    }
}
