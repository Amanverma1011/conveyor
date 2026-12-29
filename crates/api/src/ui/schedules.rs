use askama::Template;
use conveyor_core::CronSchedule;

use super::page::View;
use super::{format, render};
use crate::auth::Caller;
use crate::error::ApiResult;
use crate::{ApiStore, AppState};

struct Row {
    schedule: CronSchedule,
    next: String,
    last: String,
}

#[derive(Template)]
#[template(path = "schedules.html")]
struct Schedules {
    rows: Vec<Row>,
}

#[derive(Template)]
#[template(path = "schedules_head.html")]
struct Head;

pub(super) async fn view<S: ApiStore>(state: &AppState<S>, caller: &Caller) -> ApiResult<View> {
    let schedules = state.store.list_schedules().await?;
    let rows = schedules
        .into_iter()
        .filter(|schedule| caller.may_use(&schedule.queue))
        .map(|schedule| Row {
            next: if schedule.enabled {
                format::time(schedule.next_run_at)
            } else {
                "–".to_owned()
            },
            last: schedule
                .last_enqueued_at
                .map_or_else(|| "never".to_owned(), format::time),
            schedule,
        })
        .collect();
    Ok(View {
        title: "Schedules".to_owned(),
        fixed: render(&Head)?,
        live: render(&Schedules { rows })?,
    })
}
