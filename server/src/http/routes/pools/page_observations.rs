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

pub(super) async fn pages(
    app: &Router,
    journal: &Arc<RecoveryJournal>,
    rows: &[Reply],
    members: &PoolAddresses,
    other: &PoolAddresses,
) -> usize {
    let auth = [(HEADER, TOKEN)];
    let get_row = |family: &str, phase: &str| {
        rows.iter()
            .find(|r| r.family == family && r.row == phase && r.receipt == "success" && r.own == 1)
            .unwrap()
    };
    let mut expected = vec![Value::Null];
    // Costs 1 and 2 in the model mean a small record and a record above
    // half the byte budget. Only two large records require splitting.
    for (family, padding) in [("evm", 180_000), ("solana", 610_000)] {
        for phase in ["ready", "sent", "first"] {
            let row = get_row(family, phase);
            let n = 63 + expected.len() as u8;
            row.seed_sized(journal, n, members, [padding, 0, 0]).await;
            expected.push(row.expected(n, members).1["result"].clone());
        }
    }
    // Out-of-scope rows occupy a null position and cost no page bytes.
    // Here that row alone is bigger than the entire page limit.
    get_row("evm", "ready")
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
    assert_eq!(table.len(), 144);
    for &[a, b, left, right, split, x, y] in &table {
        let ids = [64 + a, 67 + b, 70, 71];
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
        let row = get_row(family, phase);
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
        let permits = super::super::super::PAGE_READERS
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
