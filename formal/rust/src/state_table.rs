//! Independent, exhaustive specification by phase (one row) and input
//! (one column). Known wires, existing attempts and replacement eligibility
//! are explicit, including combinations impossible in intact storage.
use super::policy::{Action, Decision, Phase};
use Action::*;
use Decision::{Deny as X, Halt as H, Reuse as R, Write};
use Phase::*;

pub const STATES: [Phase; 7] = [
    Missing,
    Ready,
    Bound,
    Rejected,
    Settled,
    Cancelled,
    Quarantined,
];

pub const INPUTS: [Action; 13] = [
    Reserve,
    Prepare,
    Authorize {
        known: false,
        replaceable: false,
    },
    Authorize {
        known: false,
        replaceable: true,
    },
    Authorize {
        known: true,
        replaceable: false,
    },
    Authorize {
        known: true,
        replaceable: true,
    },
    Reject { attempted: false },
    Reject { attempted: true },
    Cancel { attempted: false },
    Cancel { attempted: true },
    Settle { agrees: false },
    Settle { agrees: true },
    RecoverySend,
];

#[rustfmt::skip]
pub const EXPECTED: [[Decision; 13]; 7] = [
    //  Reserve       Prepare  Authorize (4)                    Reject (2)          Cancel (2)          Settle (2)                           Recovery
    [Write(Ready),    X,       X,            X,            X,X, X,               X, X,               X, X,              X,                X],
    [R,               R,       Write(Bound), Write(Bound), X,X, Write(Rejected), X, Write(Cancelled),X, X,              X,                X],
    [R,               R,       X,            Write(Bound), R,R, X,               X, X,               X, Write(Settled), Write(Settled),   R],
    [R,               X,       X,            X,            X,X, R,               X, X,               X, X,              X,                X],
    [R,               X,       X,            X,            X,X, X,               X, X,               X, H,              R,                X],
    [X,               X,       X,            X,            X,X, X,               X, R,               X, X,              X,                X],
    [X,               X,       X,            X,            X,X, X,               X, X,               X, X,              X,                X],
];

#[test]
fn every_phase_and_action() {
    for (i, phase) in STATES.iter().enumerate() {
        for (j, &input) in INPUTS.iter().enumerate() {
            assert_eq!(phase.decide(input), EXPECTED[i][j], "{phase:?} {input:?}");
        }
    }
}
