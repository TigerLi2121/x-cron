use time::macros::{format_description, offset};
use tracing::info;
use tracing_appender::non_blocking::NonBlocking;
use tracing_subscriber::fmt;
use tracing_subscriber::fmt::time::OffsetTime;

pub async fn init_log(non_blocking: NonBlocking) {
    // 日期格式化
    let timer = OffsetTime::new(
        offset!(+8),
        format_description!("[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:3]"),
    );
    let f = fmt().event_format(
        fmt::format()
            .with_ansi(false)
            .with_timer(timer)
            .with_thread_ids(true)
            .with_thread_names(true)
            .with_line_number(true)
            .compact(),
    );
    // release 输出到日志文件
    if cfg!(debug_assertions) {
        f.init();
    } else {
        f.with_writer(non_blocking).init();
    }
    info!("init log success");
}
