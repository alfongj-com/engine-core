//! Replay ordered two-ID snapshots with real, deliberately unequal row
//! sizes. The complete serialized result must match the single-ID model.
use super::*;

const PAIRS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../formal/page-observations.json"
));

pub(super) async fn post(
    app: &Router,
    pool: &str,
    headers: &[(&str, &str)],
    body: Value,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method("POST")
        .uri(format!("/v1/pools/{pool}/statuses"))
        .header("content-type", "application/json");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let code = response.status();
    if code == StatusCode::TOO_MANY_REQUESTS {
        assert_eq!(response.headers()["retry-after"], "1");
    }
    let bytes = to_bytes(response.into_body(), 65_536).await.unwrap();
    (code, serde_json::from_slice(&bytes).unwrap())
}

// Each status fixture seeds two distinct IDs in the same pool for each
// visible row and receipt outcome. One was read under a foreign name by
// the single-ID test. Here both positions are read by their owner.
pub(super) async fn execution_views(
    app: &Router,
    rows: &[Reply],
    members: &PoolAddresses,
) -> (usize, usize) {
    let visible = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| r.own == 1 && r.row != "missing")
        .map(|(n, r)| {
            let twin = rows
                .iter()
                .position(|t| {
                    t.own == 0 && t.row == r.row && t.receipt == r.receipt && t.family == r.family
                })
                .unwrap();
            let item = |i: usize| {
                let n = u8::try_from(i).unwrap();
                (
                    format!("invoice-{n}"),
                    r.expected(n, members).1["result"].clone(),
                )
            };
            (r, item(twin), item(n))
        })
        .collect::<Vec<_>>();
    assert_eq!(visible.len(), 28);
    let mut pairs = std::collections::BTreeSet::new();
    let mut total = 0;
    for (left, (a, x), _) in &visible {
        for (right, _, (b, y)) in &visible {
            assert_ne!(a, b);
            let input = json!({"transactionIds":[a,b,a]});
            let actual = post(app, "pay", &[(HEADER, TOKEN)], input).await;
            assert_eq!(
                actual,
                (StatusCode::OK, json!({"result":[x,y,x]})),
                "{left:?} {right:?}"
            );
            total += 1;
            if left.family == right.family {
                pairs.insert((&left.family, &left.row, &right.row));
            }
        }
    }
    assert_eq!(pairs.len(), 106);
    (pairs.len(), total)
}

// Keep the budget fixtures separate from the small, repeatable rows above.
// Only recovery can create the last (quarantined) row for each family.
pub(super) const SIZED: [(&str, usize, [u8; 4]); 2] = [
    ("evm", 180_000, [64, 65, 66, 77]),
    ("solana", 610_000, [67, 68, 69, 78]),
];

pub(super) fn sized_row<'a>(rows: &'a [Reply], family: &str, phase: &str) -> &'a Reply {
    rows.iter()
        .find(|r| r.family == family && r.row == phase && r.receipt == "success" && r.own == 1)
        .unwrap()
}

pub(super) async fn pages(
    app: &Router,
    journal: &Arc<RecoveryJournal>,
    rows: &[Reply],
    members: &PoolAddresses,
    other: &PoolAddresses,
) -> usize {
    let auth = [(HEADER, TOKEN)];
    let mut expected = vec![Value::Null];
    // Costs 1 and 2 in the model mean a small record and a record above
    // half the byte budget. Only two large records require splitting.
    for (family, padding, ids) in SIZED {
        for (phase, n) in ["ready", "sent", "first", "held"].into_iter().zip(ids) {
            let row = sized_row(rows, family, phase);
            if !row.held() {
                row.seed_sized(journal, n, members, [padding, 0, 0]).await;
            }
            expected.push(row.expected(n, members).1["result"].clone());
        }
    }
    // Out-of-scope rows occupy a null position and cost no page bytes.
    // Here that row alone is bigger than the entire page limit.
    sized_row(rows, "evm", "ready")
        .seed_sized(journal, 70, other, [1_100_000, 0, 0])
        .await;
    assert_eq!(request(app, "other", 70, &auth).await.0, StatusCode::OK);
    let large = json!({"transactionIds":["invoice-70"]});
    assert_eq!(
        post(app, "other", &auth, large.clone()).await.0,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert_eq!(
        post(app, "pay", &auth, large).await,
        (StatusCode::OK, json!({"result":[null]}))
    );

    let table: Vec<[usize; 7]> = serde_json::from_str(PAIRS).unwrap();
    assert_eq!(table.len(), 256);
    for &[a, b, left, right, split, x, y] in &table {
        let ids = [SIZED[0].2[a], SIZED[1].2[b], 70, 71];
        let inputs = [left, right].map(|id| format!("invoice-{}", ids[id - 1]));
        let (code, body) = post(app, "pay", &auth, json!({"transactionIds":inputs})).await;
        if split == 1 {
            assert_eq!(code, StatusCode::PAYLOAD_TOO_LARGE);
            assert!(body.get("result").is_none());
        } else {
            assert_eq!(code, StatusCode::OK);
            assert_eq!(
                body,
                json!({"result":[expected[x],expected[y]]}),
                "{inputs:?}"
            );
        }
    }

    // Exercise the SQL selection as well as the arithmetic. Charge one
    // EVM attempt even after a replacement. The Solana status path reads
    // its signature from the admission and never loads the signed wire.
    for (n, family, phase, sizes, split) in [
        (72, "evm", "sent", [550_000, 550_000, 0], true),
        (73, "evm", "original", [0, 550_000, 550_000], true),
        (74, "evm", "replaced", [0, 610_000, 0], false),
        (75, "solana", "sent", [0, 1_100_000, 0], false),
        (76, "solana", "first", [0, 0, 1_100_000], true),
    ] {
        let row = sized_row(rows, family, phase);
        row.seed_sized(journal, n, members, sizes).await;
        let (single, answer) = row.expected(n, members);
        assert_eq!(
            request(app, "pay", n, &auth).await,
            (single, answer.clone())
        );
        let (code, body) = post(
            app,
            "pay",
            &auth,
            json!({"transactionIds":["invoice-71",format!("invoice-{n}")]}),
        )
        .await;
        if split {
            assert_eq!(code, StatusCode::PAYLOAD_TOO_LARGE);
            assert!(body.get("result").is_none());
        } else {
            assert_eq!(code, StatusCode::OK);
            assert_eq!(body, json!({"result":[null,answer["result"]]}));
        }
    }
    let accepted = json!({"transactionIds":vec!["invoice-71";32]});
    assert_eq!(
        post(app, "pay", &auth, accepted.clone()).await,
        (StatusCode::OK, json!({"result":vec![Value::Null;32]}))
    );
    {
        let permits = super::super::super::STATUS_READERS
            .try_acquire_many(8)
            .unwrap();
        let (code, body) = post(app, "pay", &auth, accepted.clone()).await;
        assert_eq!(code, StatusCode::TOO_MANY_REQUESTS);
        assert!(body.get("result").is_none());
        drop(permits);
    }
    assert_eq!(
        post(app, "pay", &auth, accepted.clone()).await.0,
        StatusCode::OK
    );
    for bad in [
        json!({"transactionIds":[]}),
        json!({"transactionIds":vec!["invoice-71";33]}),
        json!({"transactionIds":["invoice-64","noop"]}),
        json!({"transactionIds":["invoice-67","wrong/id"]}),
        json!({"transactionIds":["invoice-69"],"send":true}),
    ] {
        let (code, body) = post(app, "pay", &auth, bad).await;
        assert_eq!(code, StatusCode::BAD_REQUEST);
        assert!(body.get("result").is_none());
    }
    for denied in [
        &[][..],
        &[(HEADER, "wrong")],
        &[auth[0], auth[0]],
        &[auth[0], ("x-wallet-access-token", "mixed")],
    ] {
        let (code, body) = post(app, "pay", denied, accepted.clone()).await;
        assert_eq!(code, StatusCode::BAD_REQUEST);
        assert!(body.get("result").is_none());
    }
    table.len()
}
