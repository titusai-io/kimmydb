//! Unit DV, the PEER half of D1-a (3), pinned where the raise is decided (the manager's ruling at the cure, on the
//! tester's trace, unitDV/evidence/DV-peer-half-reachability-tester.md): with an origin stalled past the stall time, an
//! entry of it can reach the ANSWERER during the requester's contact, after the answerer's `Vectors` and before the ask
//! (by another member's window, a push or a held release). The requester's cut is then unmoved and the answerer's
//! version figure is above the plain figure, and only the peer half of (3) keeps the next ask plain. No real contact
//! times that race, so this row feeds the decision the state it leaves. The stall time is zero: no clock in the row.

use std::time::Duration;

use kimmy_core::{Epoch, Hlc, NodeId, Origin, VersionVector};
use kimmy_storage::DigestMarks;

use super::*;

fn node(n: u128) -> NodeId {
    NodeId::from_bytes(n.to_be_bytes())
}

/// The maker's origin.
fn maker() -> Origin {
    Origin::new(node(9), Epoch::ZERO)
}

fn at(hlc: Hlc) -> VersionVector {
    let mut v = VersionVector::default();
    v.insert(maker(), hlc);
    v
}

/// One answered probe's marks at the maker's origin: the plain figure; the answerer holding a record above it; the
/// answerer's version figure `peer_version`; the requester holding nothing above and no version figure above.
fn marks(plain: Hlc, peer_version: Hlc) -> DigestMarks {
    DigestMarks {
        plain: at(plain),
        peer_above: at(Hlc::new(200, 0)),
        peer_version_above: at(peer_version),
        mine_above: VersionVector::default(),
        mine_version_above: VersionVector::default(),
    }
}

/// The race's state, fed to the decision. PREMISE: after `STALL_PROBES` answered probes, the stall time zero, the maker's
/// origin is raised against the answerer. Then one answered probe with the requester's cut unmoved and the answerer's
/// version figure above the plain figure. CLAIM: no raise.
#[test]
fn the_answerers_version_figure_above_the_plain_figure_ends_the_raise() {
    let answerer = node(1);
    let plain = Hlc::new(100, 0);
    let mut stalls = PeerStalls::new();
    stalls.set_digest_stall(Duration::ZERO);
    for _ in 0..STALL_PROBES {
        stalls.note_stalls(answerer, &marks(plain, Hlc::ZERO));
    }
    assert!(
        stalls.raised(answerer).contains(&maker()),
        "premise: the maker's origin is stalled past the stall time"
    );

    stalls.note_stalls(answerer, &marks(plain, Hlc::new(300, 0)));

    assert!(!stalls.raised(answerer).contains(&maker()), "CLAIM: no raise");
}
