//! Direct delivery: with `BpaBuilder::direct_delivery` on, a bundle a CLA
//! dispatches to a local service is offered to the service from memory
//! before it is stored, and the CLA's dispatch returns `Accepted` only once
//! the service's `on_deliver` has returned. A delivery the service
//! completes leaves no data in the bundle store; one it refuses is stored
//! and queued as any arrival is. A second copy of a bundle in flight is
//! never delivered twice. With the flag off, every arrival is stored first.

use core::{
    num::{NonZeroU32, NonZeroU64},
    pin::Pin,
};
use std::{
    borrow::Cow,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use futures::{pin_mut, poll};
use hardy_async::{CancellationToken, channel::unbounded, sync::spin::Once};
use hardy_bpa::{
    Bytes, async_trait,
    bpa::{Bpa, BpaRegistration},
    builder::BpaBuilder,
    bundle::{Bundle, BundleMetadata, BundleStatus},
    cla,
    filter::{Verdict, Verifier, VerifyContext, pack::FilterPack},
    node_ids::NodeIds,
    services::{self, ServiceInit},
    storage::{
        BundleMemStorage, BundleStorage, MetadataMemStorage, MetadataStorage, RecoveryResponse,
        Result as StorageResult,
    },
    stream::{Receiver, Segment, Sender},
};
use hardy_bpv7::{
    block::{Flags as BlockFlags, Type},
    builder::Builder,
    bundle::{FragmentInfo, Id},
    creation_timestamp::CreationTimestamp,
    editor::{Chunk, Editor},
    eid::{Eid, IpnNodeId, NodeId, Service},
    status_report::ReasonCode,
};
use time::OffsetDateTime;
use tokio::time::{Duration, timeout};

// flume's channel types and constructor stay qualified: their names
// collide with the imported `stream::Receiver` and hardy-async's
// `unbounded`.
//
// The tests run on the current-thread runtime: a service's delivery poller
// briefly takes a delivery lane each time it checks its queue, and on one
// thread that check never interleaves with a test's dispatch, so whether a
// direct delivery finds a free lane is decided by the test alone.

// Every delivery announces itself, holds until the test releases the
// service, pulls its stream to completion, and then completes, or refuses
// the delivery when `refuse` is set.
struct HoldService {
    sink: Once<Box<dyn services::ServiceSink>>,
    entered_tx: flume::Sender<Id>,
    release: CancellationToken,
    refuse: bool,
}

struct HoldHandles {
    entered_rx: flume::Receiver<Id>,
    // Releases every delivery, held or still to come.
    release: CancellationToken,
}

impl HoldService {
    fn new(refuse: bool) -> (Arc<Self>, HoldHandles) {
        let (entered_tx, entered_rx) = flume::unbounded();
        let release = CancellationToken::new();
        (
            Arc::new(Self {
                sink: Once::new(),
                entered_tx,
                release: release.clone(),
                refuse,
            }),
            HoldHandles {
                entered_rx,
                release,
            },
        )
    }
}

#[async_trait]
impl services::Service for HoldService {
    async fn on_register(&self, _endpoint: &Eid, sink: Box<dyn services::ServiceSink>) {
        // Held for the registration's lifetime: dropping it unregisters.
        self.sink.call_once(|| sink);
    }

    async fn on_unregister(&self) {}

    async fn on_deliver(
        &self,
        bundle_id: &Id,
        _expiry: OffsetDateTime,
        _total_len: u64,
        stream: &mut dyn Receiver<Segment>,
    ) -> services::Result<()> {
        let _ = self.entered_tx.send(bundle_id.clone());
        self.release.cancelled().await;
        loop {
            match stream.recv().await {
                Ok(Segment::Final(_)) => break,
                Ok(Segment::Next(_)) => {}
                Err(_) => return Err(services::Error::StreamCancelled),
            }
        }
        if self.refuse {
            return Err(services::Error::Disconnected);
        }
        Ok(())
    }

    async fn on_status_notify(
        &self,
        _bundle_id: &Id,
        _from: &Eid,
        _kind: services::StatusNotify,
        _reason: ReasonCode,
        _timestamp: Option<OffsetDateTime>,
    ) {
    }
}

// Injects inbound bundles, and reports each bundle it is asked to forward.
struct IngressCla {
    sink: Once<Box<dyn cla::Sink>>,
    forwarded_tx: flume::Sender<Id>,
}

#[async_trait]
impl cla::Cla for IngressCla {
    async fn on_register(
        &self,
        sink: Box<dyn cla::Sink>,
        _node_ids: &[NodeId],
        _max_bundle_size: Option<NonZeroU64>,
    ) {
        self.sink.call_once(|| sink);
    }

    async fn on_unregister(&self) {}

    async fn forward(
        &self,
        _lane: Option<u32>,
        _cla_addr: &cla::ClaAddress,
        bundle_id: &Id,
        _total_len: u64,
        _stream: &mut dyn Receiver<Segment>,
    ) -> cla::Result<cla::ForwardBundleResult> {
        let _ = self.forwarded_tx.send(bundle_id.clone());
        Ok(cla::ForwardBundleResult::Sent)
    }
}

// Bundle storage the tests can see into: counts saves, and lists what it
// holds.
struct ObservedStorage {
    inner: BundleMemStorage,
    saves: AtomicUsize,
}

impl ObservedStorage {
    fn saves(&self) -> usize {
        self.saves.load(Ordering::SeqCst)
    }

    // The bundles held.
    async fn bundles(&self) -> Vec<Bytes> {
        let (tx, rx) = unbounded();
        self.inner.recover(&tx).await.unwrap();
        drop(tx);
        let mut bundles = Vec::new();
        while let Ok((storage_name, _)) = rx.recv().await {
            bundles.push(self.inner.load(&storage_name).await.unwrap().unwrap());
        }
        bundles
    }

    // The number of bundles held.
    async fn held(&self) -> usize {
        self.bundles().await.len()
    }
}

#[async_trait]
impl BundleStorage for ObservedStorage {
    async fn recover(&self, stream: &dyn Sender<RecoveryResponse>) -> StorageResult<()> {
        self.inner.recover(stream).await
    }

    async fn load(&self, storage_name: &str) -> StorageResult<Option<Bytes>> {
        self.inner.load(storage_name).await
    }

    async fn save(&self, data: Bytes) -> StorageResult<Arc<str>> {
        self.saves.fetch_add(1, Ordering::SeqCst);
        self.inner.save(data).await
    }

    async fn delete(&self, storage_name: &str) -> StorageResult<()> {
        self.inner.delete(storage_name).await
    }
}

// Metadata storage that reports every park: each successful swap into
// `Waiting` or `WaitingForService`.
struct ObservedMetadata {
    inner: MetadataMemStorage,
    parked_tx: flume::Sender<BundleStatus>,
}

#[async_trait]
impl MetadataStorage for ObservedMetadata {
    async fn get(&self, bundle_id: &Id) -> StorageResult<Option<Bundle>> {
        self.inner.get(bundle_id).await
    }

    async fn contains(&self, bundle_id: &Id) -> StorageResult<bool> {
        self.inner.contains(bundle_id).await
    }

    async fn insert(&self, bundle: &Bundle) -> StorageResult<bool> {
        self.inner.insert(bundle).await
    }

    async fn swap_status(
        &self,
        bundle_id: &Id,
        expected: &BundleStatus,
        status: &BundleStatus,
    ) -> StorageResult<bool> {
        let swapped = self.inner.swap_status(bundle_id, expected, status).await?;
        if swapped
            && matches!(
                status,
                BundleStatus::Waiting | BundleStatus::WaitingForService { .. }
            )
        {
            let _ = self.parked_tx.send(status.clone());
        }
        Ok(swapped)
    }

    async fn tombstone_if(&self, bundle_id: &Id, expected: &BundleStatus) -> StorageResult<bool> {
        self.inner.tombstone_if(bundle_id, expected).await
    }

    async fn tombstone(&self, bundle_id: &Id) -> StorageResult<()> {
        self.inner.tombstone(bundle_id).await
    }

    async fn start_recovery(&self) {
        self.inner.start_recovery().await;
    }

    async fn confirm_exists(
        &self,
        bundle_id: &Id,
    ) -> StorageResult<Option<(BundleMetadata, BundleStatus)>> {
        self.inner.confirm_exists(bundle_id).await
    }

    async fn remove_unconfirmed(&self, stream: &dyn Sender<Bundle>) -> StorageResult<()> {
        self.inner.remove_unconfirmed(stream).await
    }

    async fn reset_peer_queue(&self, peer: u32) -> StorageResult<u64> {
        self.inner.reset_peer_queue(peer).await
    }

    async fn reset_peer_ack_pending(&self, peer: u32) -> StorageResult<u64> {
        self.inner.reset_peer_ack_pending(peer).await
    }

    async fn reset_service_queue(&self, service: &Eid) -> StorageResult<u64> {
        self.inner.reset_service_queue(service).await
    }

    async fn poll_expiry(&self, stream: &dyn Sender<Bundle>) -> StorageResult<()> {
        self.inner.poll_expiry(stream).await
    }

    async fn poll_waiting(&self, stream: &dyn Sender<Bundle>) -> StorageResult<()> {
        self.inner.poll_waiting(stream).await
    }

    async fn poll_service_waiting(
        &self,
        source: Eid,
        stream: &dyn Sender<Bundle>,
    ) -> StorageResult<()> {
        self.inner.poll_service_waiting(source, stream).await
    }

    async fn poll_adu_fragments(
        &self,
        stream: &dyn Sender<Bundle>,
        status: &BundleStatus,
    ) -> StorageResult<()> {
        self.inner.poll_adu_fragments(stream, status).await
    }

    async fn poll_pending(
        &self,
        stream: &dyn Sender<Bundle>,
        status: &BundleStatus,
        limit: usize,
    ) -> StorageResult<()> {
        self.inner.poll_pending(stream, status, limit).await
    }
}

const SERVICE: u32 = 7;

struct Rig {
    bpa: Bpa,
    metadata: Arc<ObservedMetadata>,
    // Every park the metadata store takes.
    parked_rx: flume::Receiver<BundleStatus>,
    storage: Arc<ObservedStorage>,
    // The registration holds its service weakly; the rig keeps it alive.
    _service: Arc<HoldService>,
    handles: HoldHandles,
    ingress: Arc<IngressCla>,
    // Every bundle the ingress CLA is asked to forward.
    forwarded_rx: flume::Receiver<Id>,
}

impl Rig {
    // A BPA (node 1) with the hold service registered at ipn:0.1.7 with
    // `lanes` delivery lanes, and an ingress CLA to deliver bundles to it.
    async fn new(builder: BpaBuilder, refuse: bool, lanes: u32) -> Self {
        let (parked_tx, parked_rx) = flume::unbounded();
        let metadata = Arc::new(ObservedMetadata {
            inner: MetadataMemStorage::new(None),
            parked_tx,
        });
        let storage = Arc::new(ObservedStorage {
            inner: BundleMemStorage::new(None, None),
            saves: AtomicUsize::new(0),
        });
        Self::over(builder, refuse, lanes, metadata, parked_rx, storage).await
    }

    // Shut this BPA down and start a fresh one, as `new` does, over the
    // same metadata and bundle stores: everything it held in memory, the
    // recent-id cache included, is gone.
    async fn restart(self, builder: BpaBuilder, refuse: bool, lanes: u32) -> Self {
        self.bpa.shutdown().await;
        Self::over(
            builder,
            refuse,
            lanes,
            self.metadata,
            self.parked_rx,
            self.storage,
        )
        .await
    }

    async fn over(
        builder: BpaBuilder,
        refuse: bool,
        lanes: u32,
        metadata: Arc<ObservedMetadata>,
        parked_rx: flume::Receiver<BundleStatus>,
        storage: Arc<ObservedStorage>,
    ) -> Self {
        let node_ids = NodeIds::try_from([node(1)].as_slice()).unwrap();
        let bpa = builder
            .node_ids(node_ids)
            .metadata_storage(metadata.clone())
            .bundle_storage(storage.clone())
            .build()
            .await
            .unwrap();
        bpa.start(false).await;

        let (svc, handles) = HoldService::new(refuse);
        bpa.register_service(
            Service::Ipn(SERVICE),
            svc.clone(),
            ServiceInit {
                lane_count: NonZeroU32::new(lanes).unwrap(),
            },
        )
        .await
        .unwrap();

        let (forwarded_tx, forwarded_rx) = flume::unbounded();
        let ingress = Arc::new(IngressCla {
            sink: Once::new(),
            forwarded_tx,
        });
        bpa.register_cla(
            "ingress".to_string(),
            ingress.clone(),
            None,
            cla::ClaInit::default(),
        )
        .await
        .unwrap();

        Self {
            bpa,
            metadata,
            parked_rx,
            storage,
            _service: svc,
            handles,
            ingress,
            forwarded_rx,
        }
    }

    fn sink(&self) -> &dyn cla::Sink {
        &**self.ingress.sink.get().unwrap()
    }
}

fn node(node_number: u32) -> NodeId {
    NodeId::Ipn(IpnNodeId {
        allocator_id: 0,
        node_number,
    })
}

fn service_eid() -> Eid {
    format!("ipn:0.1.{SERVICE}").parse().unwrap()
}

// A fresh bundle for the service: its id and its encoding.
fn bundle() -> (Id, Bytes) {
    let (bundle, data) = Builder::new("ipn:0.2.1".parse().unwrap(), service_eid())
        .with_payload(Cow::Borrowed(b"direct delivery".as_slice()))
        .build(CreationTimestamp::now())
        .expect("Failed to build bundle");
    (bundle.primary.id, Bytes::from(data))
}

// Event-driven wait; the timeout only bounds a regression.
async fn recv<T>(rx: &flume::Receiver<T>, what: &str) -> T {
    timeout(Duration::from_secs(10), rx.recv_async())
        .await
        .unwrap_or_else(|_| panic!("Timed out waiting for {what}"))
        .unwrap_or_else(|_| panic!("Channel gone waiting for {what}"))
}

// Drives `dispatch` until the service announces a delivery, which the
// dispatch must not outrun; the timeout only bounds a regression.
async fn drive_until_entered<F>(dispatch: &mut Pin<&mut F>, rig: &Rig) -> Id
where
    F: Future<Output = cla::Result<cla::Acceptance>>,
{
    timeout(Duration::from_secs(10), async {
        tokio::select! {
            biased;
            id = rig.handles.entered_rx.recv_async() => id.unwrap(),
            verdict = dispatch.as_mut() => {
                panic!("dispatch returned {verdict:?} before the service had the bundle")
            }
        }
    })
    .await
    .expect("Timed out waiting for the delivery")
}

// The service has the bundle before the CLA is told it is accepted: the
// dispatch is held while on_deliver is, completes Accepted once it returns,
// and the bundle store never holds the bundle.
#[tokio::test]
async fn the_dispatch_waits_for_the_service_and_stores_nothing() {
    let rig = Rig::new(Bpa::builder().direct_delivery(true), false, 1).await;
    let (id, mut data) = bundle();

    let dispatch = rig.sink().dispatch(None, None, &mut data);
    pin_mut!(dispatch);
    assert_eq!(drive_until_entered(&mut dispatch, &rig).await, id);
    assert!(
        poll!(dispatch.as_mut()).is_pending(),
        "the dispatch is held while on_deliver is"
    );

    rig.handles.release.cancel();
    assert_eq!(dispatch.await.unwrap(), cla::Acceptance::Accepted);
    rig.bpa.shutdown().await;

    assert_eq!(rig.storage.saves(), 0, "the bundle was never stored");
    assert_eq!(rig.storage.held().await, 0);
    assert!(
        rig.metadata.get(&id).await.unwrap().is_none(),
        "no live record remains"
    );
    assert!(
        rig.handles.entered_rx.is_empty(),
        "the bundle was delivered once"
    );
}

// A replay of a directly delivered bundle is refused as a duplicate: the
// delivery recorded its id.
#[tokio::test]
async fn a_replay_of_a_delivered_bundle_is_not_delivered_again() {
    let rig = Rig::new(Bpa::builder().direct_delivery(true), false, 1).await;
    let (id, data) = bundle();
    rig.handles.release.cancel();
    assert_eq!(
        rig.sink()
            .dispatch(None, None, &mut data.clone())
            .await
            .unwrap(),
        cla::Acceptance::Accepted
    );
    assert_eq!(recv(&rig.handles.entered_rx, "the delivery").await, id);

    assert_eq!(
        rig.sink()
            .dispatch(None, None, &mut data.clone())
            .await
            .unwrap(),
        cla::Acceptance::Accepted
    );
    rig.bpa.shutdown().await;

    assert!(
        rig.handles.entered_rx.is_empty(),
        "the replay is not delivered"
    );
    assert_eq!(
        rig.storage.held().await,
        0,
        "the replay's spooled data is discarded"
    );
}

// A resend of a directly delivered bundle that the recent-id cache cannot
// know, as after a restart, is refused as a duplicate: the probe of the
// metadata store finds the delivery's tombstone before the offer.
#[tokio::test]
async fn a_resend_after_a_restart_is_not_delivered_again() {
    let rig = Rig::new(Bpa::builder().direct_delivery(true), false, 1).await;
    let (id, data) = bundle();
    rig.handles.release.cancel();
    assert_eq!(
        rig.sink()
            .dispatch(None, None, &mut data.clone())
            .await
            .unwrap(),
        cla::Acceptance::Accepted
    );
    assert_eq!(recv(&rig.handles.entered_rx, "the delivery").await, id);

    let rig = rig
        .restart(Bpa::builder().direct_delivery(true), false, 1)
        .await;
    rig.handles.release.cancel();
    assert_eq!(
        rig.sink()
            .dispatch(None, None, &mut data.clone())
            .await
            .unwrap(),
        cla::Acceptance::Accepted
    );
    rig.bpa.shutdown().await;

    assert!(
        rig.handles.entered_rx.is_empty(),
        "the resend is not offered to the service"
    );
    assert_eq!(rig.storage.saves(), 1, "the resend took the stored path");
    assert_eq!(
        rig.storage.held().await,
        0,
        "the resend's spooled data is discarded"
    );
}

// A delivery the service refuses is stored before the CLA is told it is
// accepted, and parked for the service as a refused queued delivery is.
#[tokio::test]
async fn a_refused_delivery_is_stored_and_parked() {
    let rig = Rig::new(Bpa::builder().direct_delivery(true), true, 1).await;
    let (id, mut data) = bundle();
    rig.handles.release.cancel();

    assert_eq!(
        rig.sink().dispatch(None, None, &mut data).await.unwrap(),
        cla::Acceptance::Accepted
    );
    assert_eq!(rig.storage.saves(), 1, "the refused bundle was stored");
    assert!(
        rig.metadata.get(&id).await.unwrap().is_some(),
        "the refused bundle has a live record"
    );

    // The direct offer, then the queued delivery the fallback admitted,
    // which the service refuses too and which parks.
    assert_eq!(recv(&rig.handles.entered_rx, "the direct offer").await, id);
    assert_eq!(
        recv(&rig.handles.entered_rx, "the queued delivery").await,
        id
    );
    assert_eq!(
        recv(&rig.parked_rx, "the refused delivery to park").await,
        BundleStatus::WaitingForService {
            service: service_eid()
        }
    );
    assert_eq!(
        rig.metadata.get(&id).await.unwrap().expect("bundle").status,
        BundleStatus::WaitingForService {
            service: service_eid()
        }
    );
    rig.bpa.shutdown().await;
    assert_eq!(
        rig.storage.held().await,
        1,
        "the parked bundle keeps its data"
    );
}

// Two copies of one bundle in flight at once: the second waits for the
// first to settle, then is refused as a duplicate, so the service sees the
// bundle once.
#[tokio::test]
async fn concurrent_copies_are_delivered_once() {
    let rig = Rig::new(Bpa::builder().direct_delivery(true), false, 1).await;
    let (id, data) = bundle();

    let mut first_data = data.clone();
    let first = rig.sink().dispatch(None, None, &mut first_data);
    pin_mut!(first);
    assert_eq!(drive_until_entered(&mut first, &rig).await, id);

    let mut second_data = data.clone();
    let second = rig.sink().dispatch(None, None, &mut second_data);
    pin_mut!(second);
    assert!(
        poll!(second.as_mut()).is_pending(),
        "the second copy waits for the first"
    );

    rig.handles.release.cancel();
    assert_eq!(first.await.unwrap(), cla::Acceptance::Accepted);
    assert_eq!(second.await.unwrap(), cla::Acceptance::Accepted);
    rig.bpa.shutdown().await;

    assert!(
        rig.handles.entered_rx.is_empty(),
        "the second copy is never delivered"
    );
    assert_eq!(rig.storage.held().await, 0);
}

// A copy that waited on another's claim tries for the claim again once it
// is released: when the first copy's transfer is truncated (refused, so
// the id was never recorded), the waiting copy is delivered directly, not
// sent unclaimed down the stored path.
#[tokio::test]
async fn a_copy_waiting_on_a_refused_copy_is_delivered_directly() {
    // Two lanes: a delivery poller that first runs while the first copy
    // holds a lane takes the other and hands it back at once, rather than
    // queueing for the first copy's lane and taking it on release.
    let rig = Rig::new(Bpa::builder().direct_delivery(true), false, 2).await;
    let (id, data) = bundle();

    // The first copy stalls mid-payload, holding the claim.
    let (tx, mut rx) = unbounded::<Segment>();
    tx.send(Segment::Next(data.slice(..data.len() - 4)))
        .await
        .unwrap();
    let first = rig.sink().dispatch(None, None, &mut rx);
    pin_mut!(first);
    assert!(poll!(first.as_mut()).is_pending());

    let mut second_data = data.clone();
    let second = rig.sink().dispatch(None, None, &mut second_data);
    pin_mut!(second);
    assert!(
        poll!(second.as_mut()).is_pending(),
        "the second copy waits for the first"
    );
    assert!(
        rig.handles.entered_rx.is_empty(),
        "the second copy is not offered while the first holds the claim"
    );

    drop(tx);
    assert_eq!(first.await.unwrap(), cla::Acceptance::Refused);

    assert_eq!(drive_until_entered(&mut second, &rig).await, id);
    rig.handles.release.cancel();
    assert_eq!(second.await.unwrap(), cla::Acceptance::Accepted);
    rig.bpa.shutdown().await;

    assert_eq!(rig.storage.saves(), 0, "neither copy was stored");
    assert!(
        rig.handles.entered_rx.is_empty(),
        "the bundle was delivered once"
    );
}

// Direct delivery shares the service's delivery lanes: with its one lane
// busy, another bundle takes the stored path, so its dispatch completes
// while the first delivery is still held.
#[tokio::test]
async fn with_every_lane_busy_an_arrival_is_stored() {
    let rig = Rig::new(Bpa::builder().direct_delivery(true), false, 1).await;
    let (first_id, mut first_data) = bundle();
    let (second_id, mut second_data) = bundle();

    let first = rig.sink().dispatch(None, None, &mut first_data);
    pin_mut!(first);
    assert_eq!(drive_until_entered(&mut first, &rig).await, first_id);

    assert_eq!(
        rig.sink()
            .dispatch(None, None, &mut second_data)
            .await
            .unwrap(),
        cla::Acceptance::Accepted
    );
    assert_eq!(rig.storage.saves(), 1, "the second bundle was stored");

    rig.handles.release.cancel();
    assert_eq!(first.await.unwrap(), cla::Acceptance::Accepted);
    assert_eq!(
        recv(&rig.handles.entered_rx, "the queued delivery").await,
        second_id
    );
    rig.bpa.shutdown().await;
    assert_eq!(rig.storage.held().await, 0);
}

// With direct delivery off, an arrival is stored before it is delivered.
#[tokio::test]
async fn with_direct_delivery_off_an_arrival_is_stored() {
    let rig = Rig::new(Bpa::builder(), false, 1).await;
    let (id, mut data) = bundle();

    assert_eq!(
        rig.sink().dispatch(None, None, &mut data).await.unwrap(),
        cla::Acceptance::Accepted
    );
    assert_eq!(rig.storage.saves(), 1, "the arrival was stored");

    rig.handles.release.cancel();
    assert_eq!(recv(&rig.handles.entered_rx, "the delivery").await, id);
    rig.bpa.shutdown().await;
}

// A refused delivery falls back with the bundle as received, not the copy
// the offer rewrote: the stored bytes keep the unrecognised block flagged
// `delete_block_on_failure` that the delivery strips.
#[tokio::test]
async fn a_refused_delivery_is_stored_as_received() {
    let rig = Rig::new(Bpa::builder().direct_delivery(true), true, 1).await;
    let (bundle, data) = Builder::new("ipn:0.2.1".parse().unwrap(), service_eid())
        .add_extension_block(Type::Unrecognised(999))
        .unwrap()
        .with_flags(BlockFlags {
            delete_block_on_failure: true,
            ..Default::default()
        })
        .build(Cow::Borrowed(&[0xDE, 0xAD]))
        .with_payload(Cow::Borrowed(b"direct delivery".as_slice()))
        .build(CreationTimestamp::now())
        .expect("Failed to build bundle");
    let id = bundle.primary.id;
    let data = Bytes::from(data);
    rig.handles.release.cancel();

    assert_eq!(
        rig.sink()
            .dispatch(None, None, &mut data.clone())
            .await
            .unwrap(),
        cla::Acceptance::Accepted
    );
    assert_eq!(recv(&rig.handles.entered_rx, "the direct offer").await, id);
    assert_eq!(
        rig.storage.bundles().await,
        [data],
        "the stored bundle is the received bytes"
    );
    rig.bpa.shutdown().await;
}

// A fragment is never delivered directly: it is stored for reassembly,
// with a lane free and direct delivery on.
#[tokio::test]
async fn a_fragment_is_stored() {
    let rig = Rig::new(Bpa::builder().direct_delivery(true), false, 1).await;
    let payload = b"direct delivery";
    let (bundle, data) = Builder::new("ipn:0.2.1".parse().unwrap(), service_eid())
        .with_payload(Cow::Borrowed(payload.as_slice()))
        .build(CreationTimestamp::now())
        .expect("Failed to build bundle");
    let chunks = Editor::new(&bundle, &data)
        .with_fragment_info(Some(FragmentInfo {
            offset: 0,
            total_adu_length: 2 * payload.len() as u64,
        }))
        .map_err(|(_, e)| e)
        .expect("set the fragment info")
        .rebuild()
        .expect("rebuild the fragment");
    let mut fragment = Bytes::from(Chunk::flatten(chunks, &data).into_vec());
    rig.handles.release.cancel();

    assert_eq!(
        rig.sink()
            .dispatch(None, None, &mut fragment)
            .await
            .unwrap(),
        cla::Acceptance::Accepted
    );
    assert_eq!(rig.storage.saves(), 1, "the fragment was stored");
    rig.bpa.shutdown().await;

    assert!(
        rig.handles.entered_rx.is_empty(),
        "the fragment is not offered to the service"
    );
    assert_eq!(rig.storage.held().await, 1, "the fragment awaits the rest");
}

// A bundle routed onward is never delivered directly: it is stored and
// forwarded, with direct delivery on.
#[tokio::test]
async fn a_transit_bundle_is_stored_and_forwarded() {
    let rig = Rig::new(Bpa::builder().direct_delivery(true), false, 1).await;
    assert!(
        rig.sink()
            .add_peer(
                cla::ClaAddress::Private("peer".as_bytes().into()),
                &[node(3)]
            )
            .await
            .unwrap()
    );
    let (bundle, data) = Builder::new("ipn:0.2.1".parse().unwrap(), "ipn:0.3.1".parse().unwrap())
        .with_payload(Cow::Borrowed(b"transit".as_slice()))
        .build(CreationTimestamp::now())
        .expect("Failed to build bundle");
    rig.handles.release.cancel();

    assert_eq!(
        rig.sink()
            .dispatch(None, None, &mut Bytes::from(data))
            .await
            .unwrap(),
        cla::Acceptance::Accepted
    );
    assert_eq!(rig.storage.saves(), 1, "the transit bundle was stored");
    assert_eq!(
        recv(&rig.forwarded_rx, "the forward").await,
        bundle.primary.id
    );
    rig.bpa.shutdown().await;

    assert!(
        rig.handles.entered_rx.is_empty(),
        "the transit bundle is not offered to the service"
    );
}

// Drops every bundle it is handed, without a reason.
struct DropAll;

impl Verifier for DropAll {
    fn verify(&self, _ctx: &VerifyContext<'_>) -> Verdict {
        Verdict::Drop(None)
    }
}

// A direct offer the Deliver chain drops settles the arrival: nothing is
// stored, the service is never called, and the id is recorded as a
// tombstone, as the stored path's drop records it.
#[tokio::test]
async fn a_direct_offer_the_deliver_chain_drops_is_recorded() {
    let mut pack = FilterPack::new("test");
    pack.deliver_verifier("drop-all", DropAll);
    let rig = Rig::new(
        Bpa::builder().direct_delivery(true).add_filters(pack),
        false,
        1,
    )
    .await;
    let (id, mut data) = bundle();
    rig.handles.release.cancel();

    assert_eq!(
        rig.sink().dispatch(None, None, &mut data).await.unwrap(),
        cla::Acceptance::Accepted
    );
    rig.bpa.shutdown().await;

    assert!(
        rig.handles.entered_rx.is_empty(),
        "the dropped bundle is not offered to the service"
    );
    assert_eq!(
        rig.storage.saves(),
        0,
        "the dropped bundle was never stored"
    );
    assert!(
        rig.metadata.get(&id).await.unwrap().is_none(),
        "no live record"
    );
    assert!(
        rig.metadata.contains(&id).await.unwrap(),
        "the id is recorded as a tombstone"
    );
}
