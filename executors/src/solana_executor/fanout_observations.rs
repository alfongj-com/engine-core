//! Drive the live coordinator against loopback HTTP. Replay each modeled
//! response in isolation, then surround it with other callers at full width.
use super::*;

const ROWS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../formal/fanout-observations.json"
));
const CANCELLED: u8 = 1;
const ERROR: u8 = 2;

fn modeled_status(code: u8) -> Value {
    match code {
        3 => status(91, "confirmed"),
        4 => Value::Null,
        5 => status(98, "finalized"),
        _ => panic!("unrecognized response code"),
    }
}

async fn exchange(
    http: &mut Http,
    sender: &CoalescingRpcSender,
    [left, right, damage, first, second]: [u8; 5],
    layout: usize,
) -> usize {
    let n = 1 + usize::from(right != 0);
    let width = if layout == 0 { n } else { MAX_SIGNATURES };
    let positions = match layout {
        0 => [0, 1],
        1 => [0, MAX_SIGNATURES - 1],
        _ => [MAX_SIGNATURES / 2 - 1, MAX_SIGNATURES / 2],
    };
    // Extra live neighbors at the production width expose compacting,
    // poisoning and off-by-one bugs that only appear in larger batches.
    let mut signatures = (0..width)
        .map(|i| signature(10 + i as u8))
        .collect::<Vec<_>>();
    let mut values = (0..width)
        .map(|i| status(1 + i as u64, "processed"))
        .collect::<Vec<_>>();
    let mut expected = vec![if damage == 0 { ERROR } else { 0 }; width];
    for j in 0..n {
        let slot = positions[j];
        // Both distinct callers 1 and 2 submit the very same signature.
        let (key, code) = match [left, right][j] {
            1 | 2 => (1, 3),
            3 => (3, 4),
            4 => (4, 5),
            _ => panic!("unknown poll"),
        };
        signatures[slot] = signature(key);
        expected[slot] = [first, second][j];
        values[slot] = if usize::from(damage) == j + 1 {
            match layout {
                0 => json!({"unknown": SECRET}),
                1 => status(151, "finalized"), // ahead of the response context
                _ => {
                    let mut inconsistent = status(73, "finalized");
                    inconsistent["err"] = json!("AccountNotFound");
                    inconsistent
                }
            }
        } else {
            modeled_status(code)
        };
    }

    let mut receivers = signatures
        .iter()
        .map(|s| Some(enqueue(sender, s.clone())))
        .collect::<Vec<_>>();
    let wire = http.next().await;
    assert_eq!(wire.request["method"], "getSignatureStatuses");
    assert_eq!(
        wire.request["params"],
        json!([signatures,{"searchTransactionHistory":true}])
    );
    for (receiver, code) in receivers.iter_mut().zip(&expected) {
        if *code == CANCELLED {
            drop(receiver.take());
        }
    }
    assert_eq!(sender.capacity.available_permits(), MAX_OUTSTANDING - width);
    if damage == 0 {
        match layout {
            0 => wire.reply(statuses(vec![Value::Null; width - 1])),
            1 => wire.reject(),
            _ => wire.reply(json!({"value":values})), // missing context
        }
    } else {
        wire.reply(statuses(values.clone()));
    }

    for (i, receiver) in receivers.into_iter().enumerate() {
        let Some(receiver) = receiver else { continue };
        let result = receiver.await.expect("coordinator dropped a live poll");
        match expected[i] {
            ERROR => {
                let error = result.unwrap_err();
                assert!(!format!("{error:?} {error}").contains(SECRET));
            }
            0 => assert_eq!(result.unwrap(), statuses(vec![values[i].clone()])),
            code => assert_eq!(result.unwrap(), statuses(vec![modeled_status(code)])),
        }
    }
    // Also wait for HTTP completion when every receiver was dropped.
    while sender.capacity.available_permits() != MAX_OUTSTANDING {
        tokio::task::yield_now().await;
    }
    width
}

#[tokio::test]
async fn projected_responses() {
    let rows: Vec<[u8; 5]> = serde_json::from_str(ROWS).unwrap();
    assert_eq!(rows.len(), 216);
    let mut http = Http::new().await;
    let mut requests = 0;
    let mut positions = 0;
    for ms in [1, 5, 25] {
        let sender = http.sender_with_window(StatusBatchWindow::from_millis(ms).unwrap());
        for &row in &rows {
            for layout in 0..3 {
                positions += tokio::time::timeout(
                    Duration::from_secs(5),
                    exchange(&mut http, &sender, row, layout),
                )
                .await
                .unwrap_or_else(|_| panic!("poll did not resolve: {row:?} layout {layout}"));
            }
        }
        assert_eq!(sender.get_transport_stats().request_count, 648);
        requests += sender.get_transport_stats().request_count;
    }
    assert_eq!((requests, positions), (1_944, 42_696));
    assert!(http.requests.try_recv().is_err());
    if let Some(directory) = std::env::var_os("ENGINE_TLC_FANOUT") {
        std::fs::write(
            std::path::PathBuf::from(directory).join("fanout"),
            format!("{requests} {positions}"),
        )
        .unwrap();
    }
}
