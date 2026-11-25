use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

use futures::join;
use hardy_async::{CancellationToken, sync::spin::Mutex};
use hardy_bpv7::{bundle::Id, eid::Eid, status_report::ReasonCode};
use hardy_eid_patterns::EidPattern;

use super::*;
use crate::{filter::pack::chains::FilterChains, lanes};

mod admin;
mod deliver;
mod direct;
mod dispatch;
mod forward;
mod ingress;
mod originate;
mod reassemble;
mod report;
mod restart;
mod validate;

// The default bound on a single reassembled bundle. Streaming producers
// dissolved the transport-level caps that used to bound ingress implicitly,
// so the concat chokepoint enforces one; sized generously above the old
// 16 MiB wire cap to leave room for large ADUs. The cap is admission
// policy, and the end-state default is "no policy" (`None`) — this default
// exists only while ingress accumulates whole bundles in memory.
const DEFAULT_MAX_BUNDLE_SIZE: NonZeroU64 = NonZeroU64::new(64 * 1024 * 1024).unwrap();

// The allocator's per-allocation limit (`isize::MAX` bytes) is the largest
// bound a single in-memory accumulation can reach, so any configured cap is
// clamped to it once, at construction. The clamp buys two invariants: the
// advertised and enforced values are the same number by construction, and
// narrowing the cap into the `usize` domain cannot fail.
const ADDRESSABLE_CAP: NonZeroU64 = NonZeroU64::new(isize::MAX as u64).unwrap();

/// The dispatcher's plain configuration values, gathered by the builder.
pub struct Config {
    pub status_reports: bool,
    pub poll_channel_depth: NonZeroUsize,
    pub processing_pool_size: NonZeroUsize,
    /// The delivery seat cap: the most deliveries one service keeps in
    /// flight, whatever lane count it declares.
    pub delivery_lane_cap: NonZeroU32,
    /// Deliver a received bundle for a local service straight from the CLA
    /// door when it can, before storing it (see `BpaBuilder::direct_delivery`).
    pub direct_delivery: bool,
    pub max_bundle_size: Option<NonZeroU64>,
    /// Pre-drain gate: require primary-block integrity protection
    /// (RFC 9171 §4.3.1).
    pub primary_block_integrity: bool,
    /// Pre-drain gate: require a Bundle Age block on clockless bundles
    /// (RFC 9171 §4.4.2).
    pub bundle_age_required: bool,
    /// Peers whose next hop requires legacy 2-element IPN EID encoding in
    /// the per-hop rewrite stage.
    pub ipn_legacy_peers: Vec<EidPattern>,
}

/// The resolution of a hand-off offer: every exit of `offer_to_cla` and
/// `offer_to_service` is one of these variants, consumed exactly once by
/// `Dispatcher::resolve_offer`. `ForwardAckPending`/`DeliveryAckPending`
/// have no storage poller and the reaper defers their expiry, so a claim an
/// offer left unresolved would be a bundle invisible until restart — this
/// return type makes that unwritable.
#[must_use = "a hand-off claim must be resolved"]
enum OfferOutcome {
    /// The hand-off completed: the bundle left the node (transfer) or was
    /// consumed by the service (delivery).
    Completed(bundle::Bundle),
    /// Terminal failure: drop with the reason (reported), or delete
    /// silently when the filter gave none.
    Dropped(bundle::Bundle, Option<ReasonCode>),
    /// Park for a future opportunity, closing the park-vs-poll window
    /// against the routing snapshot captured when the flight began.
    Parked(bundle::Bundle, bundle::BundleStatus, routing::RibSnapshot),
    /// Deliberate detach: the CLA owns the transfer (`Accepted`) and
    /// resolves the claim later via `transfer_outcome`.
    Detached(bundle::Bundle),
    /// Re-enter dispatch for a fresh routing decision.
    Redispatch(bundle::Bundle),
}

/// Which hand-off produced an [`OfferOutcome`] — completion reports and
/// counters differ.
enum OfferKind {
    Forward,
    Delivery,
}

pub(crate) struct Dispatcher {
    tasks: hardy_async::TaskPool,
    processing_pool: hardy_async::BoundedTaskPool,
    store: Arc<storage::store::Store>,
    rib: Arc<routing::Rib>,
    key_provider: Arc<dyn keys::KeyProvider>,
    filters: FilterChains,
    cla_registry: hardy_async::sync::spin::Once<Arc<cla::registry::ClaRegistry>>,

    // Dispatch queue
    dispatch_tx: storage::channel::Sender,

    // Config options
    status_reports: bool,
    node_ids: Arc<node_ids::NodeIds>,
    poll_channel_depth: usize,
    delivery_lane_cap: NonZeroU32,
    direct_delivery: bool,
    // The ids of received bundles that may be delivered from the CLA door,
    // each mapped to the latch its arrival fires once its outcome is
    // recorded; see `direct::DirectClaim`.
    direct_in_flight: Mutex<HashMap<Id, CancellationToken>>,
    max_bundle_size: Option<NonZeroU64>,
    primary_block_integrity: bool,
    bundle_age_required: bool,
    ipn_legacy_peers: Vec<EidPattern>,
}

impl Dispatcher {
    /// Construct the dispatcher and return it with a deferred-start closure
    /// for the dispatch-queue consumer.
    ///
    /// The closure demands the CLA registry by value and wires it before
    /// spawning the consumer, because the dispatch channel's storage poller
    /// recovers persisted `DispatchPending` bundles as soon as the consumer
    /// drains them, and processing one dereferences the registry. It owns
    /// the channel receiver, so a second start path cannot exist.
    pub fn new(
        config: Config,
        node_ids: Arc<node_ids::NodeIds>,
        store: Arc<storage::store::Store>,
        rib: Arc<routing::Rib>,
        key_provider: Arc<dyn keys::KeyProvider>,
        filters: FilterChains,
    ) -> (Arc<Self>, impl FnOnce(Arc<cla::registry::ClaRegistry>)) {
        if config.status_reports {
            warn!("Bundle status reports are enabled");
        }

        let poll_channel_depth_usize: usize = config.poll_channel_depth.into();

        // Create the dispatch queue channel. DispatchPending marks "queued":
        // the consumer claims each bundle to Dispatching on dequeue, so the
        // channel's storage poller (which recovers by this status) can never
        // re-queue a bundle that is already being processed.
        let (dispatch_tx, dispatch_rx) = store.channel(
            bundle::BundleStatus::DispatchPending,
            poll_channel_depth_usize,
        );

        let dispatcher = Arc::new(Self {
            tasks: hardy_async::TaskPool::new(),
            processing_pool: hardy_async::BoundedTaskPool::new(config.processing_pool_size),
            store,
            rib,
            key_provider,
            filters,
            cla_registry: hardy_async::sync::spin::Once::new(),
            dispatch_tx,
            status_reports: config.status_reports,
            node_ids,
            poll_channel_depth: poll_channel_depth_usize,
            delivery_lane_cap: config.delivery_lane_cap,
            direct_delivery: config.direct_delivery,
            direct_in_flight: Mutex::new(HashMap::new()),
            // Interim: an unset cap takes the private default while ingress
            // buffers in memory; streaming makes "no policy" the default.
            max_bundle_size: Some(
                config
                    .max_bundle_size
                    .unwrap_or(DEFAULT_MAX_BUNDLE_SIZE)
                    .min(ADDRESSABLE_CAP),
            ),
            primary_block_integrity: config.primary_block_integrity,
            bundle_age_required: config.bundle_age_required,
            ipn_legacy_peers: config.ipn_legacy_peers,
        });

        let d = dispatcher.clone();
        (dispatcher, move |cla_registry| {
            d.cla_registry.call_once(|| cla_registry);
            let dispatcher = d.clone();
            hardy_async::spawn!(d.tasks, "dispatch_queue_consumer", async move {
                dispatcher.run_dispatch_queue(dispatch_rx).await
            });
        })
    }

    // The dispatch size-cap policy, folded into the effective value
    // advertised to CLAs at registration; `None` = no policy.
    pub(crate) fn max_bundle_size(&self) -> Option<NonZeroU64> {
        self.max_bundle_size
    }

    // The cap in the wire domain, where declared lengths are compared: no
    // policy leaves only the allocator's addressable bound, and any
    // configured cap was clamped to it at construction.
    fn max_bundle_size_wire(&self) -> u64 {
        self.max_bundle_size.unwrap_or(ADDRESSABLE_CAP).get()
    }

    // The cap as an in-memory accumulation bound: the wire cap, which the
    // construction-time clamp guarantees fits a `usize`.
    // TODO: interim seam — the streaming pipeline derives the whole-bundle
    // length in the u64 domain and spools payloads to storage, removing this
    // usize-domain bound entirely (see docs/streaming_pipeline_design.md).
    fn max_bundle_size_mem(&self) -> usize {
        usize::try_from(self.max_bundle_size_wire())
            .trace_expect("cap clamped to the addressable bound at construction")
    }

    fn cla_registry(&self) -> &Arc<cla::registry::ClaRegistry> {
        // Other readers (poll_waiting, driven from Rib::start) cannot be
        // proven wired by the type system; this expect is the backstop.
        self.cla_registry
            .get()
            .trace_expect("CLA registry not initialized")
    }

    pub async fn shutdown(&self) {
        self.dispatch_tx.close();
        self.processing_pool.shutdown().await;
        self.tasks.shutdown().await;
    }

    /// Load a bundle's data for the caller to act on, resolving the bundle
    /// instead if it has expired (`LifetimeExpired`) or its data is missing
    /// (`DepletedStorage`).
    ///
    /// This is the last checkpoint before the bundle is acted on, and it
    /// resolves whatever it refuses rather than leave it to the reaper: the
    /// hand-off callers have already claimed the bundle (`ForwardAckPending`,
    /// `DeliveryAckPending`), and the reaper defers those claims, so a bundle
    /// left to it would leave the claim dangling. The expiry check follows
    /// the load, which takes real time, so a hand-off never commences for a
    /// bundle that expired during it. Like every drop, the resolution is
    /// conditional on the caller's status snapshot: where another resolver
    /// got there first — the reaper, or a sweep that moved the claimed
    /// bundle on — its resolution stands, and this one stays silent.
    #[cfg_attr(feature = "instrument", instrument(skip_all))]
    async fn load_data_or_drop(&self, bundle: bundle::Bundle) -> Option<(bundle::Bundle, Bytes)> {
        let storage_name = bundle
            .metadata
            .storage_name
            .as_ref()
            .trace_expect("Bundle without storage_name reached load_data_or_drop");

        let data = self.store.load_data(storage_name).await;
        if bundle.has_expired() {
            self.drop_bundle(bundle, ReasonCode::LifetimeExpired).await;
            return None;
        }
        let Some(data) = data else {
            // Deleted while queued, and not by the reaper.
            self.drop_bundle(bundle, ReasonCode::DepletedStorage).await;
            return None;
        };
        Some((bundle, data))
    }

    // Every drop is a terminal resolution, claimed with a conditional
    // tombstone. Callers own their bundle through the pipeline's claim
    // discipline, but the reaper expires bundles regardless of owner, so
    // any drop can race it, and it races them. Losing the claim means
    // another resolver's deletion report has gone out; this one stays
    // silent rather than contradict it. Callers therefore pass a bundle
    // whose metadata is already stored, with a current status snapshot.
    #[cfg_attr(feature = "instrument", instrument(skip(self, bundle)))]
    pub async fn drop_bundle(&self, bundle: bundle::Bundle, reason: ReasonCode) {
        if !self.store.tombstone_if(&bundle).await {
            debug!(
                "Drop of bundle {} lost the resolution race, ignored",
                bundle.id()
            );
            return;
        }
        metrics::counter!("bpa.bundle.dropped", "reason" => crate::otel_metrics::reason_label(&reason)).increment(1);
        self.report_bundle_deletion(&bundle, reason).await;
        self.delete_bundle(bundle).await
    }

    /// Park a claimed bundle for a future opportunity, closing the
    /// park-vs-poll window.
    ///
    /// The park is a conditional swap: the reaper or a sweep can resolve the
    /// bundle at any await, and a park must never resurrect a tombstone. On
    /// a win, if the route table changed while the bundle was in flight
    /// (`seen` is captured when the flight begins), the event's poll took
    /// its snapshot before this park was visible and cannot have seen the
    /// bundle — so re-enter dispatch once instead of sleeping. Re-dispatch
    /// only fires when the table actually changed, so a deterministic
    /// failure cannot spin; and a racing poll that *did* see the park
    /// arbitrates through the claim-back CAS, so exactly one side proceeds.
    ///
    /// A re-dispatch discards the in-hand copy and re-enters from the
    /// persisted representation: parks persist status only, and a failure
    /// exit may hand in a bundle carrying in-memory rewrites (hop count,
    /// filter mutations) whose block extents no longer index the stored
    /// bytes. Reloading here keeps that invariant in one place instead of
    /// at every caller's exit.
    pub async fn park_bundle(
        &self,
        mut bundle: bundle::Bundle,
        parked: bundle::BundleStatus,
        seen: &routing::RibSnapshot,
    ) {
        if !self.store.swap_status(&mut bundle, &parked).await {
            debug!("Bundle already resolved, dropping duplicate copy");
            return;
        }

        if self.rib.table_changed_since(seen)
            && self
                .store
                .swap_status(&mut bundle, &bundle::BundleStatus::Dispatching)
                .await
        {
            let Some(bundle) = self.store.get_metadata(bundle.id()).await else {
                // Someone resolved the bundle after the swap (e.g. the
                // reaper dropped it as expired); their resolution stands.
                debug!("Re-dispatch lost the bundle to a concurrent resolution");
                return;
            };
            debug!("Routing changed mid-flight, re-dispatching parked bundle");
            return self.dispatch_bundle(bundle).await;
        }

        self.store.watch_bundle(bundle).await
    }

    #[cfg_attr(feature = "instrument", instrument(skip(self, bundle)))]
    async fn delete_bundle(&self, bundle: bundle::Bundle) {
        // Delete the bundle from the bundle store
        if let Some(storage_name) = &bundle.metadata.storage_name {
            self.store.delete_data(storage_name).await;
        }
        self.store.tombstone_metadata(bundle.id()).await;

        metrics::gauge!("bpa.bundle.status", "state" => crate::otel_metrics::status_label(&bundle.status)).decrement(1.0);
    }

    /// Resolve a hand-off offer's outcome — the single consumer of
    /// [`OfferOutcome`], shared by forwarding and delivery.
    async fn resolve_offer(&self, kind: OfferKind, outcome: OfferOutcome) {
        match outcome {
            OfferOutcome::Completed(bundle) => {
                // The terminal claim is a conditional tombstone: a
                // concurrent resolver (a peer sweep mid-transfer, a restart
                // re-park) may have got there first, and losing the claim
                // means its resolution has gone out — this one stays silent
                // rather than contradict it.
                if !self.store.tombstone_if(&bundle).await {
                    debug!(
                        "Hand-off completion for {} lost the resolution race, ignored",
                        bundle.id()
                    );
                    return;
                }
                match kind {
                    OfferKind::Forward => {
                        metrics::counter!("bpa.bundle.forwarded").increment(1);
                        self.report_bundle_forwarded(&bundle).await;
                    }
                    OfferKind::Delivery => {
                        metrics::counter!("bpa.bundle.delivered").increment(1);
                        self.report_bundle_delivery(&bundle).await;
                    }
                }
                // Not drop_bundle(): a completed hand-off is not a
                // 'dropped bundle'.
                self.report_bundle_deletion(&bundle, ReasonCode::NoAdditionalInformation)
                    .await;
                self.delete_bundle(bundle).await
            }
            OfferOutcome::Dropped(bundle, Some(reason)) => self.drop_bundle(bundle, reason).await,
            OfferOutcome::Dropped(bundle, None) => self.delete_bundle(bundle).await,
            OfferOutcome::Parked(bundle, parked, seen) => {
                self.park_bundle(bundle, parked, &seen).await
            }
            OfferOutcome::Detached(bundle) => {
                // The counterparty owns the hand-off and resolves the claim
                // later (`transfer_outcome`). The watch stays armed even
                // though the expiry pass defers this status: if a peer
                // sweep parks the bundle before its expiry, the live entry
                // still reaps it promptly.
                self.store.watch_bundle(bundle).await
            }
            OfferOutcome::Redispatch(bundle) => self.dispatch_bundle(bundle).await,
        }
    }

    /// Create a per-service delivery channel: the hybrid storage channel
    /// whose target status is `DeliverPending { service }`. The channel's
    /// creation-time poll recovers any bundle already persisted in that
    /// status for this EID. The sender becomes the `Service`'s constructor
    /// argument; the receiver goes to
    /// [`start_delivery_queue`](Self::start_delivery_queue) once the
    /// service is published.
    pub fn new_delivery_channel(
        &self,
        service_eid: &Eid,
    ) -> (
        storage::channel::Sender,
        hardy_async::closeable::Receiver<bundle::Bundle>,
    ) {
        self.store.channel(
            bundle::BundleStatus::DeliverPending {
                service: service_eid.clone(),
            },
            self.poll_channel_depth,
        )
    }

    /// Spawn a published service's delivery consumer. Mirrors the per-peer
    /// egress queues (`cla::peers`), including their lanes: the consumer
    /// keeps up to the service's effective lanes of deliveries in flight —
    /// its declared lane count, one unless it opted into more, bounded by
    /// the delivery seat cap — each running as a task of its own. While
    /// every lane is busy the consumer pulls nothing more, so the queue's
    /// channel fills and spills to storage; with one lane, deliveries run
    /// one at a time in queue order. Deliveries start in queue order and
    /// may complete out of order. Once the queue closes (unregistration)
    /// and drains, the consumer exits only after its in-flight deliveries
    /// have finished.
    pub fn start_delivery_queue(
        self: &Arc<Self>,
        service: Arc<services::registry::Service>,
        rx: hardy_async::closeable::Receiver<bundle::Bundle>,
    ) {
        let dispatcher = self.clone();
        let lanes = service.lane_budget(|| {
            lanes::budget(lanes::effective(
                Some(service.lane_count),
                self.delivery_lane_cap,
            ))
        });
        hardy_async::spawn!(self.tasks, "delivery_queue_poller", async move {
            let deliveries = dispatcher.tasks.clone();
            lanes::drain(&rx, &lanes, |bundle, lane| {
                let dispatcher = dispatcher.clone();
                let service = service.clone();
                hardy_async::spawn!(deliveries, "delivery", async move {
                    dispatcher.deliver_bundle(service, bundle).await;
                    drop(lane);
                })
            })
            .await
        });
    }

    pub async fn poll_service_waiting(self: &Arc<Self>, source: &Eid) {
        let (stream, rx) = hardy_async::channel::bounded::<bundle::Bundle>(self.poll_channel_depth);

        let dispatcher = self.clone();

        join!(
            async {
                self.store
                    .poll_service_waiting(source.clone(), &stream)
                    .await;
                drop(stream);
            },
            async {
                while let Ok(mut bundle) = rx.recv().await {
                    // Claim the bundle out of WaitingForService: overlapping
                    // polls (a re-registering service) or a concurrent cancel
                    // must not dispatch — and potentially deliver — the same
                    // bundle twice
                    if !dispatcher
                        .store
                        .swap_status(&mut bundle, &bundle::BundleStatus::Dispatching)
                        .await
                    {
                        debug!("Service-waiting bundle already claimed, skipping");
                        continue;
                    }
                    dispatcher.dispatch_bundle(bundle).await;
                }
            }
        );
    }

    fn key_provider(
        &self,
    ) -> impl Fn(&hardy_bpv7::Bundle, &[u8]) -> Box<dyn hardy_bpv7::bpsec::key::KeySource> + Clone + '_
    {
        |bundle, data| self.key_provider.key_source(bundle, data)
    }

    fn key_source(
        &self,
        bundle: &hardy_bpv7::Bundle,
        data: &[u8],
    ) -> Box<dyn hardy_bpv7::bpsec::key::KeySource> {
        self.key_provider.key_source(bundle, data)
    }

    // Applies the §E block removals the ingress gate deferred (RFC 9172
    // §5.1.1 failure-drops and honoured `delete_block_on_failure` unknowns)
    // to a bundle's wire form for one output attempt, ahead of the door's
    // filter chain; the stored bundle keeps the blocks. The rebuilt block map
    // replaces the record's, so the pair stays consistent (the primary is
    // never replaced). Nothing scheduled costs one branch. bpv7's cascade
    // retains, rather than fails on, a removal it cannot complete for want of
    // a key; the bytes were validated at ingress, so any failure here is a
    // BPA bug or storage corruption, and fatal.
    fn strip_removed_blocks(&self, bundle: &mut bundle::Bundle, data: Bytes) -> Bytes {
        use hardy_bpv7::bpsec::edit::BPSecEditor;

        if bundle.metadata.to_remove.is_empty() {
            return data;
        }
        let hardy_bpv7::parse::Parsed {
            data, bundle: raw, ..
        } = hardy_bpv7::parse::parse(data).trace_expect("The stored bundle's bytes do not decode");
        let key_source = self.key_source(&raw, &data);
        let to_remove = bundle.metadata.to_remove.iter().copied().collect();
        let (editor, _) = hardy_bpv7::editor::Editor::new(&raw, &data)
            .remove_blocks(to_remove, key_source.as_ref())
            .map_err(|(_, e)| e)
            .trace_expect("The scheduled block removals failed");
        let (stripped, chunks) = editor
            .rebuild_bundle()
            .trace_expect("The scheduled block removals failed to rebuild the bundle");
        bundle.bpv7.blocks = stripped.blocks;
        hardy_bpv7::editor::Chunk::flatten_bytes(chunks, data)
    }
}

// Fixtures shared by the dispatcher's submodule tests.
#[cfg(test)]
pub mod tests {
    use hardy_bpv7::{
        builder::Builder,
        bundle::Flags,
        creation_timestamp::CreationTimestamp,
        dtn_time::DtnTime,
        eid::{IpnNodeId, NodeId},
        status_report::AdministrativeRecord,
    };
    use portable_atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::{
        node_ids::NodeIds,
        storage::{
            BundleMemStorage, BundleStorage, MetadataMemStorage, MetadataStorage, RecoveryResponse,
            Result as StorageResult,
        },
        stream::Sender,
    };

    // A dispatcher over the given stores, with no filters, no legacy peers
    // and no status reports.
    pub async fn dispatcher(
        metadata_store: Arc<MetadataMemStorage>,
        data_store: Arc<dyn BundleStorage>,
    ) -> Arc<Dispatcher> {
        build(metadata_store, data_store, false).await
    }

    // As `dispatcher`, with status reports on: a requested deletion report
    // stays readable in the stores (see `deletion_reasons`), because
    // nothing consumes the dispatch queue.
    pub async fn reporting_dispatcher(
        metadata_store: Arc<MetadataMemStorage>,
        data_store: Arc<dyn BundleStorage>,
    ) -> Arc<Dispatcher> {
        build(metadata_store, data_store, true).await
    }

    async fn build(
        metadata_store: Arc<MetadataMemStorage>,
        data_store: Arc<dyn BundleStorage>,
        status_reports: bool,
    ) -> Arc<Dispatcher> {
        let store = Arc::new(storage::store::Store::new(
            NonZeroUsize::new(16).unwrap(),
            metadata_store,
            data_store,
        ));
        let node_ids = Arc::new(
            NodeIds::try_from(
                [NodeId::Ipn(IpnNodeId {
                    allocator_id: 0,
                    node_number: 1,
                })]
                .as_slice(),
            )
            .unwrap(),
        );
        let rib = routing::RibBuilder::new()
            .build(node_ids.clone(), store.clone())
            .await
            .unwrap();
        let filters = crate::filter::pack::chains::FilterChains::freeze(Vec::new());
        let (dispatcher, _start) = Dispatcher::new(
            Config {
                status_reports,
                poll_channel_depth: NonZeroUsize::new(16).unwrap(),
                processing_pool_size: NonZeroUsize::new(4).unwrap(),
                delivery_lane_cap: NonZeroU32::MIN,
                direct_delivery: false,
                max_bundle_size: None,
                primary_block_integrity: false,
                bundle_age_required: false,
                ipn_legacy_peers: Vec::new(),
            },
            node_ids,
            store,
            rib,
            Arc::new(crate::keys::NullKeyProvider),
            filters,
        );
        dispatcher
    }

    // In-memory bundle storage that counts every load, whether or not it
    // finds the data.
    pub struct CountingBundleStorage {
        inner: BundleMemStorage,
        loads: AtomicUsize,
    }

    impl CountingBundleStorage {
        pub fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: BundleMemStorage::new(None, None),
                loads: AtomicUsize::new(0),
            })
        }

        pub fn loads(&self) -> usize {
            self.loads.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl BundleStorage for CountingBundleStorage {
        async fn recover(&self, stream: &dyn Sender<RecoveryResponse>) -> StorageResult<()> {
            self.inner.recover(stream).await
        }

        async fn load(&self, storage_name: &str) -> StorageResult<Option<Bytes>> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            self.inner.load(storage_name).await
        }

        async fn save(&self, data: Bytes) -> StorageResult<Arc<str>> {
            self.inner.save(data).await
        }

        async fn delete(&self, storage_name: &str) -> StorageResult<()> {
            self.inner.delete(storage_name).await
        }
    }

    // In-memory bundle storage whose every load signals its entry, then
    // parks until the test drops the release sender, so a test can act
    // while a load is in progress.
    pub struct GatedBundleStorage {
        inner: BundleMemStorage,
        entered_tx: flume::Sender<()>,
        release_rx: flume::Receiver<()>,
    }

    impl GatedBundleStorage {
        // The storage, the receiver each load's entry signals, and the
        // sender whose drop releases the loads.
        pub fn new() -> (Arc<Self>, flume::Receiver<()>, flume::Sender<()>) {
            let (entered_tx, entered_rx) = flume::unbounded();
            let (release_tx, release_rx) = flume::bounded(1);
            (
                Arc::new(Self {
                    inner: BundleMemStorage::new(None, None),
                    entered_tx,
                    release_rx,
                }),
                entered_rx,
                release_tx,
            )
        }
    }

    #[async_trait]
    impl BundleStorage for GatedBundleStorage {
        async fn recover(&self, stream: &dyn Sender<RecoveryResponse>) -> StorageResult<()> {
            self.inner.recover(stream).await
        }

        async fn load(&self, storage_name: &str) -> StorageResult<Option<Bytes>> {
            let _ = self.entered_tx.send(());
            let _ = self.release_rx.recv_async().await;
            self.inner.load(storage_name).await
        }

        async fn save(&self, data: Bytes) -> StorageResult<Arc<str>> {
            self.inner.save(data).await
        }

        async fn delete(&self, storage_name: &str) -> StorageResult<()> {
            self.inner.delete(storage_name).await
        }
    }

    // Seeds `data` as a queue holds it: stored, with its metadata in
    // `status`. Returns the copy the queue delivers.
    pub async fn seed(
        metadata_store: &MetadataMemStorage,
        data_store: &dyn BundleStorage,
        data: Bytes,
        status: bundle::BundleStatus,
    ) -> bundle::Bundle {
        let storage_name = data_store.save(data.clone()).await.unwrap();
        let mut metadata = bundle::BundleMetadata::originated();
        metadata.storage_name = Some(storage_name);
        let bundle = bundle::Bundle {
            bpv7: crate::bundle::parse::parse_validate_with_provider(
                data,
                hardy_bpv7::bpsec::no_keys,
            )
            .unwrap(),
            metadata,
            status,
        };
        assert!(metadata_store.insert(&bundle).await.unwrap());
        bundle
    }

    // The reason of every deletion report a `reporting_dispatcher` has
    // queued: each report bundle is stored and left in DispatchPending.
    pub async fn deletion_reasons(
        metadata_store: &MetadataMemStorage,
        data_store: &dyn BundleStorage,
    ) -> Vec<ReasonCode> {
        let (tx, rx) = hardy_async::channel::bounded(16);
        metadata_store
            .poll_pending(&tx, &bundle::BundleStatus::DispatchPending, 16)
            .await
            .unwrap();
        drop(tx);
        let mut reasons = Vec::new();
        while let Ok(report) = rx.recv().await {
            let data = data_store
                .load(report.metadata.storage_name.as_ref().unwrap())
                .await
                .unwrap()
                .unwrap();
            let payload = report.bpv7.blocks[&1].payload(&data).unwrap();
            let AdministrativeRecord::BundleStatusReport(status) =
                hardy_cbor::decode::parse(payload).unwrap();
            assert!(status.deleted.is_some(), "a deletion report");
            reasons.push(status.reason);
        }
        reasons
    }

    // A bundle from ipn:0.2.1 to `destination` requesting a deletion report,
    // with a day's lifetime: created now, or two days ago, and so expired.
    pub fn bundle_data(destination: &str, expired: bool) -> Bytes {
        let timestamp = if expired {
            let past = time::OffsetDateTime::now_utc() - time::Duration::days(2);
            CreationTimestamp::from_parts(Some(DtnTime::saturating_from(past)), 1)
        } else {
            CreationTimestamp::now()
        };
        let (_, data) = Builder::new("ipn:0.2.1".parse().unwrap(), destination.parse().unwrap())
            .with_flags(Flags {
                delete_report_requested: true,
                ..Default::default()
            })
            .with_lifetime(core::time::Duration::from_secs(24 * 60 * 60))
            .with_payload(b"queued".to_vec().into())
            .build(timestamp)
            .unwrap();
        Bytes::from(data)
    }

    const CLAIMED: bundle::BundleStatus = bundle::BundleStatus::ForwardAckPending { peer: 7 };

    // The load is the last checkpoint before a claimed bundle is acted on,
    // and the reaper defers the claim: a bundle found expired after it is
    // dropped as LifetimeExpired, data and all, never handed off.
    #[tokio::test]
    async fn a_claimed_bundle_that_has_expired_is_dropped() {
        let metadata_store = Arc::new(MetadataMemStorage::new(None));
        let data_store = CountingBundleStorage::new();
        let dispatcher = reporting_dispatcher(metadata_store.clone(), data_store.clone()).await;
        let bundle = seed(
            &metadata_store,
            &*data_store,
            bundle_data("ipn:0.3.2", true),
            CLAIMED,
        )
        .await;
        let bundle_id = bundle.id().clone();
        let storage_name = bundle.metadata.storage_name.clone().unwrap();

        assert!(dispatcher.load_data_or_drop(bundle).await.is_none());
        assert!(
            metadata_store.get(&bundle_id).await.unwrap().is_none(),
            "the claim is resolved"
        );
        assert!(
            data_store.load(&storage_name).await.unwrap().is_none(),
            "the data is deleted"
        );
        assert_eq!(
            deletion_reasons(&metadata_store, &*data_store).await,
            [ReasonCode::LifetimeExpired]
        );
    }

    // An expired claimed bundle whose data has gone is the load's to
    // resolve too: the reaper defers the claim, so the load tombstones it
    // with exactly one LifetimeExpired report rather than leave it.
    #[tokio::test]
    async fn a_claimed_expired_bundle_whose_data_is_missing_is_dropped() {
        let metadata_store = Arc::new(MetadataMemStorage::new(None));
        let data_store = CountingBundleStorage::new();
        let dispatcher = reporting_dispatcher(metadata_store.clone(), data_store.clone()).await;
        let bundle = seed(
            &metadata_store,
            &*data_store,
            bundle_data("ipn:0.3.2", true),
            CLAIMED,
        )
        .await;
        let bundle_id = bundle.id().clone();
        data_store
            .delete(bundle.metadata.storage_name.as_ref().unwrap())
            .await
            .unwrap();

        assert!(dispatcher.load_data_or_drop(bundle).await.is_none());
        assert!(
            metadata_store.get(&bundle_id).await.unwrap().is_none(),
            "the claim is resolved"
        );
        assert_eq!(
            deletion_reasons(&metadata_store, &*data_store).await,
            [ReasonCode::LifetimeExpired]
        );
    }

    // A sweep may move a claimed bundle on while its data loads (a peer
    // removal resets ForwardAckPending to Waiting): the drop that follows a
    // failed load is conditioned on the claimed status, so it loses, and
    // the sweep's resolution stands, unreported.
    #[tokio::test]
    async fn a_swept_claim_is_left_to_the_sweep() {
        let metadata_store = Arc::new(MetadataMemStorage::new(None));
        let data_store = CountingBundleStorage::new();
        let dispatcher = reporting_dispatcher(metadata_store.clone(), data_store.clone()).await;
        let bundle = seed(
            &metadata_store,
            &*data_store,
            bundle_data("ipn:0.3.2", false),
            CLAIMED,
        )
        .await;
        let bundle_id = bundle.id().clone();
        assert!(dispatcher.store.reset_peer_ack_pending(7).await);
        data_store
            .delete(bundle.metadata.storage_name.as_ref().unwrap())
            .await
            .unwrap();

        assert!(dispatcher.load_data_or_drop(bundle).await.is_none());
        assert_eq!(
            metadata_store
                .get(&bundle_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            bundle::BundleStatus::Waiting
        );
        assert_eq!(deletion_reasons(&metadata_store, &*data_store).await, []);
    }
}
