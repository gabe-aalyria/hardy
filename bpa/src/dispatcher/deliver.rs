// `Bpv7Error` disambiguates the bpv7 wire-format error from this crate's
// `Error` in scope via the parent module.
use hardy_bpv7::{
    Error as Bpv7Error,
    block::Payload,
    bpsec,
    parse::{self, Parsed},
    status_report::ReasonCode,
};

use super::*;
use crate::services::registry::{Service, ServiceImpl};

impl Dispatcher {
    #[cfg_attr(feature = "instrument", instrument(skip(self, bundle),fields(bundle.id = %bundle.id())))]
    pub(super) async fn deliver_bundle(&self, service: Arc<Service>, mut bundle: bundle::Bundle) {
        // The claim key and every park in the offer use the canonical
        // registration EID stored at construction — the exact key
        // `poll_service_waiting` matches on re-registration. The bundle's
        // own destination can be a different Eid variant for the same
        // endpoint (e.g. LegacyIpn vs Ipn) and would never match.
        let service_eid = service.eid().clone();

        // Snapshot the routing table before the claim: the parks in the
        // offer re-check it to close the park-vs-poll window (see
        // park_bundle).
        let seen = self.rib.table_snapshot();

        // A registration's consumer still drains the copies buffered in its
        // queue once the service has begun unregistering (cancellation is
        // its first step). The unregister sweep resolves the queued bundles
        // themselves, and the same endpoint's next registration may already
        // have queued one again under the same status, so a copy claimed
        // here would take that bundle from it: act on none of them.
        if service.cancel.is_cancelled() {
            debug!("Service unregistering, leaving the queued copy to the sweep");
            return;
        }

        // Delivery commits at the claim below — the reaper defers a claimed
        // delivery — so never claim a bundle that has already expired:
        // resolve it as the reaper would.
        if bundle.has_expired() {
            return self.drop_bundle(bundle, ReasonCode::LifetimeExpired).await;
        }

        // Claim the bundle out of its delivery queue before loading its data
        // and offering it. The claim must be a conditional swap: the
        // delivery channel is at-least-once, so a duplicate copy recovered
        // by the storage poller must lose here rather than produce a second
        // delivery, and it loses before the load, so a duplicate costs one
        // metadata compare-and-swap, never a read of the whole bundle. The
        // new status also marks the point past which the delivery cannot be
        // recalled: the reaper defers it, and the unregister sweep only
        // touches the queued status.
        if !self
            .store
            .swap_status(
                &mut bundle,
                &bundle::BundleStatus::DeliveryAckPending {
                    service: service_eid.clone(),
                },
            )
            .await
        {
            debug!("Bundle already claimed for delivery or swept, skipping offer");
            return;
        }

        // Every exit from here resolves the claim: a load that finds the
        // data missing, or the bundle expired meanwhile, drops it, and the
        // offer's outcome is the claim's resolution.
        let Some((bundle, data)) = self.load_data_or_drop(bundle).await else {
            return;
        };

        // The unregister sweep moves only queued deliveries, never this
        // claim, so a service that began unregistering while the data
        // loaded shows only through its registration's cancellation, checked
        // again here. Park the bundle for the next
        // registration, as a delivery the departing service refused would
        // be, rather than offer it to a service that is going: an
        // in-process service could see on_deliver after on_unregister. This
        // leaves only the window between the claim and on_deliver that the
        // claim has always had, and does not close it.
        if service.cancel.is_cancelled() {
            debug!("Service unregistered during the load, parking the bundle");
            return self
                .park_bundle(
                    bundle,
                    bundle::BundleStatus::WaitingForService {
                        service: service_eid,
                    },
                    &seen,
                )
                .await;
        }

        self.resolve_offer(
            OfferKind::Delivery,
            self.offer_to_service(service, service_eid, bundle, data, seen)
                .await,
        )
        .await
    }

    /// Offer a claimed bundle to its service. Runs strictly inside the
    /// `DeliveryAckPending` claim: every exit is an [`OfferOutcome`] the
    /// caller resolves, so the claim cannot dangle.
    pub(super) async fn offer_to_service(
        &self,
        service: Arc<Service>,
        service_eid: Eid,
        mut bundle: bundle::Bundle,
        data: Bytes,
        seen: routing::RibSnapshot,
    ) -> OfferOutcome {
        // The §E removals the ingress gate deferred apply first, so the
        // Deliver chain sees the bundle as it will be delivered, and the
        // strip can never delete a Rewriter's insert into a removed block's
        // number.
        let data = self.strip_removed_blocks(&mut bundle, data);

        // Deliver chain: Rewriters (transport-block strip), then Verifiers.
        let (bundle, mut data) = match self.filters.run_deliver(bundle, data, &*self.key_provider) {
            filter::ChainOutcome::Continue(bundle, data) => (bundle, data),
            filter::ChainOutcome::Drop(bundle, reason) => {
                return OfferOutcome::Dropped(bundle, reason);
            }
        };

        let delivery_result = match &service.service {
            ServiceImpl::LowLevel(svc) => {
                // Pass raw bundle bytes to low-level services: the whole
                // bundle is in hand, so it travels as a single Final segment.
                let total_len = data.len() as u64;
                svc.on_deliver(bundle.id(), bundle.expiry(), total_len, &mut data)
                    .await
            }
            ServiceImpl::Application(app) => {
                // Extract and decrypt payload for Application.
                // KeyProvider needs a &Bundle; scope the parse
                // as a match expression so the parse OperationSets
                // (which contain `Rc<…>` and are therefore `!Send`) are
                // dropped at the arm boundary, before any `.await` in
                // this async fn. Consume `data` into the parse and work
                // from the authoritative buffer it returns (the streaming
                // path concatenates pushes), converting the payload to an
                // owned `Bytes` (zero-copy for the unencrypted case via
                // `slice_ref`) before the arm ends.
                let payload_result = match parse::parse(data) {
                    Ok(Parsed {
                        data: buf,
                        bundle: raw,
                        bcbs: bcb_ops,
                        ..
                    }) => {
                        let key_source = self.key_source(&raw, &buf);
                        match bpsec::DecryptingReader::new(
                            &raw.blocks,
                            &buf,
                            &bcb_ops,
                            &*key_source,
                        )
                        .into_block_data(1)
                        .and_then(|p| p.ok_or(Bpv7Error::Altered))
                        {
                            Ok(Payload::Borrowed(s)) => Ok(buf.slice_ref(s)),
                            Ok(Payload::Decrypted(d)) => Ok(Bytes::from_owner(d)),
                            Err(e) => Err(e),
                        }
                    }
                    Err(e) => Err(e),
                };

                let mut payload = match payload_result {
                    Err(Bpv7Error::InvalidBPSec(bpsec::Error::NoKey)) => {
                        // TODO: We are unable to decrypt the payload, what do we do?
                        // For now, park for the next registration (which may
                        // bring usable keys).
                        debug!("Failed to decrypt payload: No valid keys");
                        return OfferOutcome::Parked(
                            bundle,
                            bundle::BundleStatus::WaitingForService {
                                service: service_eid,
                            },
                            seen,
                        );
                    }
                    Err(e) => {
                        // Other decryption error - skip delivery
                        debug!("Received an invalid payload: {e}");

                        // TODO: This is where we can wrap the damaged bundle in a "Junk Bundle Payload" and forward it to a 'lost+found' endpoint.  For now we just drop it.

                        return OfferOutcome::Dropped(
                            bundle,
                            Some(ReasonCode::BlockUnintelligible),
                        );
                    }
                    Ok(payload) => payload,
                };

                // As for low-level services, the whole payload is in hand,
                // so it travels as a single Final segment.
                let total_len = payload.len() as u64;
                app.on_deliver(
                    bundle.id(),
                    bundle.expiry(),
                    bundle.primary().flags.app_ack_requested,
                    total_len,
                    &mut payload,
                )
                .await
            }
        };

        if let Err(e) = delivery_result {
            debug!("Service delivery deferred: {e}");
            // Park under the registration EID for the next registration; the
            // park re-checks the routing snapshot, so a service that
            // (re-)registered while this delivery was in flight re-dispatches
            // the bundle instead of stranding it (see park_bundle).
            return OfferOutcome::Parked(
                bundle,
                bundle::BundleStatus::WaitingForService {
                    service: service_eid,
                },
                seen,
            );
        }

        OfferOutcome::Completed(bundle)
    }
}

#[cfg(test)]
mod tests {
    // `ServiceId` keeps bpv7's service identifier apart from the registry's
    // `Service` imported above; `services::Service`, the trait, stays
    // qualified for the same reason.
    use hardy_bpv7::{bundle::Id, eid::Service as ServiceId};

    use super::*;
    use crate::{
        dispatcher::tests::{
            CountingBundleStorage, bundle_data, deletion_reasons, reporting_dispatcher, seed,
        },
        services::ServiceInit,
        storage::{BundleStorage, MetadataMemStorage, MetadataStorage},
        stream::{Receiver, Segment},
    };

    const SERVICE: &str = "ipn:0.1.7";

    // Records each delivery, and completes it.
    struct RecordingService {
        deliveries_tx: flume::Sender<Id>,
    }

    #[async_trait]
    impl services::Service for RecordingService {
        async fn on_register(&self, _endpoint: &Eid, _sink: Box<dyn services::ServiceSink>) {}

        async fn on_unregister(&self) {}

        async fn on_deliver(
            &self,
            bundle_id: &Id,
            _expiry: time::OffsetDateTime,
            _total_len: u64,
            _stream: &mut dyn Receiver<Segment>,
        ) -> services::Result<()> {
            let _ = self.deliveries_tx.send(bundle_id.clone());
            Ok(())
        }

        async fn on_status_notify(
            &self,
            _bundle_id: &Id,
            _from: &Eid,
            _kind: services::StatusNotify,
            _reason: ReasonCode,
            _timestamp: Option<time::OffsetDateTime>,
        ) {
        }
    }

    // The registration `deliver_bundle` delivers to, with its live delivery
    // queue, recording each delivery.
    fn recording_service(dispatcher: &Dispatcher) -> (Arc<Service>, flume::Receiver<Id>) {
        let (deliveries_tx, deliveries_rx) = flume::bounded(16);
        let eid: Eid = SERVICE.parse().unwrap();
        let (tx, _rx) = dispatcher.new_delivery_channel(&eid);
        let service = Service::new(
            ServiceImpl::LowLevel(Arc::new(RecordingService { deliveries_tx })),
            ServiceId::Ipn(7),
            eid,
            tx,
            ServiceInit::default(),
        );
        (service, deliveries_rx)
    }

    fn queued() -> bundle::BundleStatus {
        bundle::BundleStatus::DeliverPending {
            service: SERVICE.parse().unwrap(),
        }
    }

    // deliver_bundle never commences a delivery for an expired bundle: the
    // pre-claim expiry checkpoint resolves it as LifetimeExpired before its
    // data is loaded or the service sees it.
    #[tokio::test]
    async fn an_expired_queued_bundle_is_never_loaded() {
        let metadata_store = Arc::new(MetadataMemStorage::new(None));
        let data_store = CountingBundleStorage::new();
        let dispatcher = reporting_dispatcher(metadata_store.clone(), data_store.clone()).await;
        let (service, deliveries_rx) = recording_service(&dispatcher);
        let bundle = seed(
            &metadata_store,
            &*data_store,
            bundle_data(SERVICE, true),
            queued(),
        )
        .await;

        dispatcher.deliver_bundle(service, bundle).await;

        assert!(deliveries_rx.try_recv().is_err(), "nothing is delivered");
        assert_eq!(data_store.loads(), 0, "an expired bundle is never loaded");
        assert_eq!(
            deletion_reasons(&metadata_store, &*data_store).await,
            [ReasonCode::LifetimeExpired]
        );
    }

    // A departing registration's consumer still drains its buffered copies
    // after the service begins unregistering. The bundle such a copy names
    // may already be queued again, under the same status, for the
    // endpoint's next registration: the copy must leave it there, unclaimed
    // and unloaded, not take it to the departing service.
    #[tokio::test]
    async fn a_departing_service_leaves_its_queued_copies() {
        let metadata_store = Arc::new(MetadataMemStorage::new(None));
        let data_store = CountingBundleStorage::new();
        let dispatcher = reporting_dispatcher(metadata_store.clone(), data_store.clone()).await;
        let (service, deliveries_rx) = recording_service(&dispatcher);
        let bundle = seed(
            &metadata_store,
            &*data_store,
            bundle_data(SERVICE, false),
            queued(),
        )
        .await;
        let bundle_id = bundle.id().clone();
        service.cancel.cancel();

        dispatcher.deliver_bundle(service, bundle).await;

        assert!(deliveries_rx.try_recv().is_err(), "nothing is delivered");
        assert_eq!(data_store.loads(), 0, "the copy is never loaded");
        assert_eq!(
            metadata_store
                .get(&bundle_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            queued(),
            "the bundle stays queued for the next registration"
        );
    }

    // The delivery channel delivers at-least-once, so a duplicate copy of
    // a queued bundle can reach `deliver_bundle` after the first copy has
    // been delivered. The duplicate loses the claim before touching bundle
    // storage: one load, one delivery.
    #[tokio::test]
    async fn a_duplicate_copy_loses_the_claim_without_loading() {
        let metadata_store = Arc::new(MetadataMemStorage::new(None));
        let data_store = CountingBundleStorage::new();
        let dispatcher = reporting_dispatcher(metadata_store.clone(), data_store.clone()).await;
        let (service, deliveries_rx) = recording_service(&dispatcher);
        let bundle = seed(
            &metadata_store,
            &*data_store,
            bundle_data(SERVICE, false),
            queued(),
        )
        .await;
        let duplicate = bundle.clone();
        let bundle_id = bundle.id().clone();

        dispatcher.deliver_bundle(service.clone(), bundle).await;
        assert_eq!(deliveries_rx.try_recv().unwrap(), bundle_id);
        assert_eq!(data_store.loads(), 1);

        dispatcher.deliver_bundle(service, duplicate).await;
        assert_eq!(data_store.loads(), 1, "the duplicate never loads");
        assert!(
            deliveries_rx.try_recv().is_err(),
            "the duplicate is not delivered"
        );
        assert_eq!(
            deletion_reasons(&metadata_store, &*data_store).await,
            [ReasonCode::NoAdditionalInformation],
            "only the delivery resolves the bundle"
        );
    }

    // A queued bundle whose data has gone is claimed, found missing at the
    // load, and dropped with `DepletedStorage` from its claim, so the
    // claim — which the reaper defers — never dangles.
    #[tokio::test]
    async fn a_claimed_bundle_whose_data_is_missing_is_dropped() {
        let metadata_store = Arc::new(MetadataMemStorage::new(None));
        let data_store = CountingBundleStorage::new();
        let dispatcher = reporting_dispatcher(metadata_store.clone(), data_store.clone()).await;
        let (service, deliveries_rx) = recording_service(&dispatcher);
        let bundle = seed(
            &metadata_store,
            &*data_store,
            bundle_data(SERVICE, false),
            queued(),
        )
        .await;
        let bundle_id = bundle.id().clone();
        data_store
            .delete(bundle.metadata.storage_name.as_ref().unwrap())
            .await
            .unwrap();

        dispatcher.deliver_bundle(service, bundle).await;

        assert!(deliveries_rx.try_recv().is_err(), "nothing is delivered");
        assert!(
            metadata_store.get(&bundle_id).await.unwrap().is_none(),
            "the claim is resolved"
        );
        assert_eq!(
            deletion_reasons(&metadata_store, &*data_store).await,
            [ReasonCode::DepletedStorage]
        );
    }
}
