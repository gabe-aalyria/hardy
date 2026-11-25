// Direct delivery: a received bundle for a local service is offered to the
// service from memory, straight from the CLA door, and stored only if the
// service refuses it. See `Dispatcher::deliver_direct`.

use hardy_async::{CancellationToken, OwnedSemaphorePermit, sync::spin::Mutex};
use hardy_bpv7::{bundle::Id, status_report::ReasonCode};
use tracing::debug;

use super::{Dispatcher, OfferOutcome, ingress::Received};
use crate::{
    Arc, Bytes, HashMap,
    bundle::{Bundle, BundleStatus},
    hash_map,
    otel_metrics::reason_label,
    routing::{Decision, DispatchAction},
    services::registry::Service,
};

// A received bundle's claim on its id while it may be delivered from the
// CLA door.
//
// A direct delivery writes no metadata before the service has the bundle,
// so the store's atomic duplicate check cannot see it. The claim stands in
// for that check: a second copy of the id that arrives while the claim is
// held waits until it is released, then takes the claim itself and checks
// for a record of the id; if the first copy recorded it, the second takes
// the stored path, where `insert_metadata` refuses it. The claim is held
// for the rest of the arrival's ingress, whichever path it takes, and
// released (waking any waiting copy) when dropped.
pub struct DirectClaim<'a> {
    in_flight: &'a Mutex<HashMap<Id, CancellationToken>>,
    id: Id,
    settled: CancellationToken,
    service: Arc<Service>,
}

impl DirectClaim<'_> {
    // The service the arrival is routed to.
    pub fn service(&self) -> &Arc<Service> {
        &self.service
    }

    // A free delivery lane of the claimed service, if it is not
    // unregistering: the direct path shares the service's lane budget with
    // its delivery queue.
    pub fn take_lane(&self) -> Option<OwnedSemaphorePermit> {
        if self.service.cancel.is_cancelled() {
            return None;
        }
        self.service.try_take_lane()
    }
}

impl Drop for DirectClaim<'_> {
    fn drop(&mut self) {
        self.in_flight.lock().remove(&self.id);
        self.settled.cancel();
    }
}

// How a direct delivery ended. Returned once per arrival and consumed at
// once, like `OfferOutcome`: boxing the fallback's bundle would cost an
// allocation for nothing.
#[allow(clippy::large_enum_variant)]
pub enum DirectOutcome {
    // The arrival is settled, with this verdict for the CLA.
    Done(Received),
    // The service did not take the bundle: store it, as received, and
    // admit it on the stored path.
    Fallback(Bundle, Bytes),
}

impl Dispatcher {
    // Claim an admitted arrival for direct delivery, if it is a candidate:
    // direct delivery is on, the route is a local service, and the bundle
    // is whole. While another copy holds the claim, this waits for it to be
    // released. `None` sends the arrival down the stored path: it is not a
    // candidate, or its id is already recorded (the store refuses it).
    pub(super) async fn claim_direct_delivery(
        &self,
        bundle: &Bundle,
        decision: &Decision,
    ) -> Option<DirectClaim<'_>> {
        if !self.direct_delivery || bundle.id().fragment_info.is_some() {
            return None;
        }
        let Some(DispatchAction::Deliver(service)) = &decision.action else {
            return None;
        };
        // A woken copy tries again: the copy it waited on may have ended
        // without recording the id (a truncated transfer is refused), and
        // the stored path must not run unclaimed beside a later copy's
        // direct delivery.
        let claim = loop {
            let settled = match self.direct_in_flight.lock().entry(bundle.id().clone()) {
                hash_map::Entry::Occupied(entry) => entry.get().clone(),
                hash_map::Entry::Vacant(entry) => {
                    let settled = CancellationToken::new();
                    entry.insert(settled.clone());
                    break DirectClaim {
                        in_flight: &self.direct_in_flight,
                        id: bundle.id().clone(),
                        settled,
                        service: service.clone(),
                    };
                }
            };
            debug!("Another copy of {} is in flight, waiting", bundle.id());
            settled.cancelled().await;
        };

        // The duplicate check runs under the claim, a woken copy's included,
        // so a copy that records the id and releases its claim cannot slip
        // in between the check and the claim. It sees every copy that
        // recorded the id before, whether delivered directly (a tombstone)
        // or stored (a record in any status, still queued included). The
        // recent-id cache answers a replay from memory; on a miss the
        // metadata store is probed, at one lookup per direct candidate. A
        // hit drops the claim, waking any waiting copy to find the id in
        // the cache.
        if self.store.seen_recently(bundle.id()) || self.store.contains_metadata(bundle.id()).await
        {
            debug!(
                "{} is already recorded, storing it as a duplicate",
                bundle.id()
            );
            return None;
        }
        Some(claim)
    }

    // Offer a received bundle, drained into memory and not stored, to its
    // service, holding one of the service's delivery lanes.
    //
    // Durability: the CLA is told a bundle is accepted only once it is
    // durable, here or in the service. A delivery the service completes
    // (its `on_deliver` returned `Ok`) needs no stored copy, so the id is
    // recorded only as a tombstone, for duplicate suppression. A delivery
    // the service refuses falls back: the caller stores the bundle and
    // admits it on the stored path, so it is queued for the service as if
    // it had never been offered, and the acceptance waits for that store.
    //
    // Restart: no metadata exists for the bundle until the offer has
    // ended, so a restart has nothing to recover for a delivery in flight.
    // If the process stops before the service has the bundle, the CLA was
    // never told it was accepted, so the sender keeps custody and resends.
    // If it stops after the service has the bundle but before the CLA's
    // acknowledgement, the sender resends and the service may see the
    // bundle twice: at-least-once, as the stored path's window between
    // `on_deliver` and its tombstone is.
    //
    // Coupling: the CLA's dispatch of this bundle, and so the
    // acknowledgement its peer waits for, is held until the service's
    // `on_deliver` returns.
    pub(super) async fn deliver_direct(
        &self,
        bundle: Bundle,
        data: Bytes,
        service: Arc<Service>,
        lane: OwnedSemaphorePermit,
    ) -> DirectOutcome {
        // Checked again after the drain, as the queued delivery checks after
        // its load: a bundle that expired, or a service that began
        // unregistering, meanwhile is left to the stored path, which
        // resolves both as it does for any queued delivery.
        if bundle.has_expired() || service.cancel.is_cancelled() {
            debug!("Direct delivery of {} no longer possible", bundle.id());
            metrics::counter!("bpa.bundle.delivered.direct_fallback").increment(1);
            return DirectOutcome::Fallback(bundle, data);
        }

        let service_eid = service.eid().clone();

        // The offer may rewrite the bundle it is given (the §E strip, the
        // Deliver chain's Rewriters), so it gets a copy, and a refused
        // delivery falls back with the bundle and bytes as received. The
        // copy carries the delivery's in-memory status, never persisted, for
        // the offer's parks to start from.
        let mut offered = bundle.clone();
        offered.status = BundleStatus::DeliveryAckPending {
            service: service_eid.clone(),
        };
        // The snapshot is the offer's input for its parks, which a fallback
        // never applies: the stored path decides again if the table changed.
        let outcome = self
            .offer_to_service(
                service,
                service_eid,
                offered,
                data.clone(),
                self.rib.table_snapshot(),
            )
            .await;

        // The offer is over: hand the lane back before anything else, so a
        // fallback's queued delivery can take it.
        drop(lane);

        match outcome {
            OfferOutcome::Completed(delivered) => {
                // Record the id for duplicate suppression. A refusal means
                // another copy recorded the id during the offer, one that
                // took the stored path without a claim (it was not routed to
                // this service when it arrived); the service has this one
                // regardless, so the arrival still counts as delivered, and
                // the other copy goes its own way.
                // TODO(direct-delivery): a crash between the insert and the
                // tombstone leaves a live record without data, which
                // restart reports as an orphan (a spurious deletion
                // report); a backend insert-as-tombstone would remove it.
                if self.store.insert_metadata(&bundle).await {
                    self.store.tombstone_metadata(bundle.id()).await;
                } else {
                    debug!(
                        "Directly delivered {}, whose id another copy recorded meanwhile",
                        bundle.id()
                    );
                }
                metrics::counter!("bpa.bundle.delivered").increment(1);
                metrics::counter!("bpa.bundle.delivered.direct").increment(1);
                self.report_bundle_delivery(&delivered).await;
                // A completed delivery is not a 'dropped bundle'.
                self.report_bundle_deletion(&delivered, ReasonCode::NoAdditionalInformation)
                    .await;
                DirectOutcome::Done(Received::Dispatched)
            }
            OfferOutcome::Parked(..) => {
                // The service refused the delivery or is going: the parks
                // the offer chose apply to a stored bundle, and this one is
                // not stored yet.
                debug!("Direct delivery refused, storing {}", bundle.id());
                metrics::counter!("bpa.bundle.delivered.direct_fallback").increment(1);
                DirectOutcome::Fallback(bundle, data)
            }
            OfferOutcome::Dropped(dropped, reason) => {
                // The Deliver chain dropped it. Record the id as the stored
                // path's drop does, unless another copy recorded it during
                // the offer, in which case this copy is the duplicate.
                if !self.store.insert_metadata(&bundle).await {
                    metrics::counter!("bpa.bundle.received.duplicate").increment(1);
                    return DirectOutcome::Done(Received::Disposed);
                }
                self.store.tombstone_metadata(bundle.id()).await;
                if let Some(reason) = reason {
                    metrics::counter!("bpa.bundle.dropped", "reason" => reason_label(&reason))
                        .increment(1);
                    self.report_bundle_deletion(&dropped, reason).await;
                }
                DirectOutcome::Done(Received::Disposed)
            }
            // A service offer completes, parks or drops; only a CLA offer
            // detaches or re-dispatches.
            OfferOutcome::Detached(_) | OfferOutcome::Redispatch(_) => {
                unreachable!("a service offer neither detaches nor re-dispatches")
            }
        }
    }
}
