use std::collections::VecDeque;

use redis::streams::{StreamDeletionPolicy, XAckDelStatusCode};
use serde::Serialize;
use serde_json::json;

use crate::{
    AppState, CONSUMER_GROUP, LogLevel, RuntimeResponse, SERVICE, SchedulerError, SchedulerResult,
    log, now_ms, post_runtime,
};

use super::super::{Consumer, OutcomePlan, QueueMessage};
use super::outcome::{decide_outcome, queue_outcome_label};
use super::retry::{
    record_queue_dispatch_failures, record_queue_messages, retry_messages_batch,
    terminal_messages_batch,
};

pub(crate) fn queue_ack_command(
    stream_key: &str,
    ids: &[impl redis::ToSingleRedisArg],
) -> redis::Cmd {
    redis::Cmd::xack_del(
        stream_key,
        CONSUMER_GROUP,
        ids,
        StreamDeletionPolicy::KeepRef,
    )
}

pub(crate) async fn apply_queue_outcome(
    state: &AppState,
    res: &RuntimeResponse,
    messages: Vec<QueueMessage>,
    stream_key: &str,
    consumer: &Consumer,
) -> SchedulerResult<()> {
    match decide_outcome(res, messages) {
        OutcomePlan::RetryAll {
            kind,
            reason,
            messages,
        } => {
            if kind == "transport_error" {
                log(
                    state,
                    LogLevel::Warn,
                    "queue_dispatch_transport_error",
                    json!({
                        "worker_id": consumer.worker_id,
                        "queue": consumer.queue,
                        "error_message": reason,
                    }),
                );
            } else {
                log(
                    state,
                    LogLevel::Warn,
                    if kind == "loader_error" {
                        "queue_dispatch_loader_error"
                    } else {
                        "queue_dispatch_handler_error"
                    },
                    json!({
                        "worker_id": consumer.worker_id,
                        "queue": consumer.queue,
                        "reason": reason,
                    }),
                );
            }
            let retry_all_count = messages.len();
            let retries = messages
                .into_iter()
                .map(|msg| (msg, consumer.retry_delay_secs))
                .collect::<Vec<_>>();
            retry_messages_batch(state, retries, stream_key, consumer).await?;
            record_queue_dispatch_failures(&state.metrics, kind, retry_all_count);
        }
        OutcomePlan::TerminalAll {
            kind,
            reason,
            messages,
        } => {
            let terminal_count = messages.len();
            log(
                state,
                LogLevel::Warn,
                "queue_dispatch_terminal_error",
                json!({
                    "worker_id": consumer.worker_id,
                    "queue": consumer.queue,
                    "kind": kind,
                    "reason": reason.clone(),
                    "message_count": terminal_count,
                }),
            );
            terminal_messages_batch(state, messages, stream_key, consumer, &reason).await?;
            record_queue_dispatch_failures(&state.metrics, kind, terminal_count);
        }
        OutcomePlan::Normal { to_ack, to_retry } => {
            if !to_ack.is_empty() {
                let ids = to_ack
                    .into_iter()
                    .map(|message| message.stream_id)
                    .collect::<Vec<_>>();
                let replies: Vec<XAckDelStatusCode> = state
                    .data_redis
                    .with_conn(async |mut conn| {
                        queue_ack_command(stream_key, &ids)
                            .query_async(&mut conn)
                            .await
                    })
                    .await?;
                // A concurrent delivery or orphan sweep can retire a pending ID first.
                let acked = replies
                    .into_iter()
                    .filter(|status| *status == XAckDelStatusCode::AcknowledgedAndDeleted)
                    .count();
                record_queue_messages(&state.metrics, "ack", acked);
            }
            let retries = to_retry
                .into_iter()
                .map(|(msg, delay)| (msg, delay.unwrap_or(consumer.retry_delay_secs)))
                .collect::<Vec<_>>();
            retry_messages_batch(state, retries, stream_key, consumer).await?;
        }
    }
    Ok(())
}

fn queue_dispatch_request_id(
    kind: &str,
    instance_id: &str,
    queue: &str,
    offset: usize,
    split_depth: usize,
) -> String {
    let base = format!("{kind}-{instance_id}-{}-{queue}-{offset}", now_ms());
    if split_depth == 0 {
        base
    } else {
        format!("{base}-split{split_depth}")
    }
}

fn should_split_oversized_batch(res: &RuntimeResponse, batch_len: usize) -> bool {
    // Splitting depends on the authoritative status, not on retaining its response body.
    res.status == Some(413) && batch_len > 1
}

fn split_oversized_batch(
    mut messages: Vec<QueueMessage>,
) -> Option<(Vec<QueueMessage>, Vec<QueueMessage>)> {
    if messages.len() <= 1 {
        return None;
    }
    let right = messages.split_off(messages.len() / 2);
    Some((messages, right))
}

#[derive(Serialize)]
struct QueueRuntimeRequest<'a> {
    queue: &'a str,
    messages: &'a [QueueMessage],
}

pub(crate) async fn dispatch_messages(
    state: &AppState,
    messages: Vec<QueueMessage>,
    stream_key: &str,
    consumer: &Consumer,
    kind: &str,
) -> SchedulerResult<()> {
    let size = consumer.max_batch_size;
    let mut messages = messages.into_iter();
    let mut batch_offset = 0;
    loop {
        let batch = messages.by_ref().take(size).collect::<Vec<_>>();
        if batch.is_empty() {
            break;
        }
        let batch_size = batch.len();
        let mut pending = VecDeque::from([(batch_offset, 0_usize, batch)]);
        while let Some((offset, split_depth, batch)) = pending.pop_front() {
            let request_id = queue_dispatch_request_id(
                kind,
                &state.instance_id,
                &consumer.queue,
                offset,
                split_depth,
            );
            let fired_at = now_ms();
            let body = QueueRuntimeRequest {
                queue: &consumer.queue,
                messages: &batch,
            };
            let res =
                post_runtime(state, "/_queued", &body, &consumer.worker_id, &request_id).await;
            let duration_ms = now_ms() - fired_at;
            let outcome = queue_outcome_label(&res);
            state.metrics.observe(
                "queue_batch_duration_ms",
                &[("service", SERVICE), ("outcome", outcome)],
                duration_ms as f64,
            );
            log(
                state,
                LogLevel::Info,
                "queue_batch_dispatched",
                json!({
                    "request_id": request_id.as_str(),
                    "worker_id": consumer.worker_id,
                    "queue": consumer.queue,
                    "batch_size": batch.len(),
                    "max_batch_timeout_ms": consumer.max_batch_timeout_ms,
                    "duration_ms": duration_ms,
                    "outcome": outcome,
                }),
            );
            if should_split_oversized_batch(&res, batch.len()) {
                let batch_size = batch.len();
                let Some((left, right)) = split_oversized_batch(batch) else {
                    let err = SchedulerError::internal_error(
                        "oversized queue batch split requested for single-message batch",
                    );
                    log(
                        state,
                        LogLevel::Error,
                        "queue_batch_split_failed",
                        json!({
                            "request_id": request_id,
                            "worker_id": consumer.worker_id,
                            "queue": consumer.queue,
                            "batch_size": batch_size,
                            "error_code": err.code,
                            "error_message": err.message.as_str(),
                        }),
                    );
                    return Err(err);
                };
                let right_offset = offset + left.len();
                log(
                    state,
                    LogLevel::Warn,
                    "queue_batch_split_after_oversize",
                    json!({
                        "request_id": request_id,
                        "worker_id": consumer.worker_id,
                        "queue": consumer.queue,
                        "left_size": left.len(),
                        "right_size": right.len(),
                    }),
                );
                pending.push_front((right_offset, split_depth + 1, right));
                pending.push_front((offset, split_depth + 1, left));
                continue;
            }
            apply_queue_outcome(state, &res, batch, stream_key, consumer).await?;
        }
        batch_offset += batch_size;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures::parse_packed_commands;

    #[test]
    fn queue_ack_sends_all_ids_once_and_preserves_other_groups_pending_references() {
        let command = queue_ack_command("queue:demo:jobs:s", &["1-0", "2-0"]);
        assert_eq!(
            parse_packed_commands(&command.get_packed_command()),
            [vec![
                "XACKDEL",
                "queue:demo:jobs:s",
                "wdl-scheduler",
                "KEEPREF",
                "IDS",
                "2",
                "1-0",
                "2-0",
            ]]
        );
    }

    fn msg(id: &str, stream_id: &str) -> QueueMessage {
        QueueMessage {
            stream_id: stream_id.to_string(),
            id: id.to_string(),
            body_b64: "aGVsbG8=".to_string(),
            content_type: "text".to_string(),
            attempts: "0".to_string(),
            first_seen_ms: "1699999999999".to_string(),
        }
    }

    #[test]
    fn oversized_runtime_batches_split_until_single_message() {
        let batch = vec![
            msg("a", "1-0"),
            msg("b", "2-0"),
            msg("c", "3-0"),
            msg("d", "4-0"),
            msg("e", "5-0"),
        ];
        let (left, right) = split_oversized_batch(batch).expect("batch should split");

        assert_eq!(
            left.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            ["a", "b"]
        );
        assert_eq!(
            right.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            ["c", "d", "e"]
        );
        assert!(split_oversized_batch(vec![msg("single", "1-0")]).is_none());
    }

    #[test]
    fn only_multi_message_413_batches_are_split_before_outcome_mapping() {
        let oversized = RuntimeResponse {
            status: Some(413),
            json: None,
            text: Some("payload too large".to_string()),
            error: None,
        };
        let auth = RuntimeResponse {
            status: Some(401),
            json: None,
            text: Some("unauthorized".to_string()),
            error: None,
        };
        let unread_oversized = RuntimeResponse {
            status: Some(413),
            json: None,
            text: None,
            error: Some("runtime response body exceeds limit".to_string()),
        };

        assert!(should_split_oversized_batch(&oversized, 2));
        assert!(!should_split_oversized_batch(&oversized, 1));
        assert!(!should_split_oversized_batch(&auth, 2));
        assert!(should_split_oversized_batch(&unread_oversized, 2));
        assert!(!should_split_oversized_batch(&unread_oversized, 1));
    }
}
