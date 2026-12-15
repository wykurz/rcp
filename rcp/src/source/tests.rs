use super::*;
use crate::tla_trace::{SourceEvent, SourceObserver};
use futures::FutureExt as _;
use tokio::io::AsyncReadExt as _;

tokio::task_local! {
    pub(super) static SOURCE_OBSERVER: Option<SourceObserver>;
}

/// Report a pending acquisition only when the resource was exhausted before its first poll.
///
/// Tokio can also return Pending when a task runs out of cooperative budget.
pub(super) async fn on_contention<F: Future>(
    future: F,
    exhausted: impl FnOnce() -> bool,
    report: impl FnOnce(),
) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut report = exhausted().then_some(report);
    std::future::poll_fn(|cx| {
        let result = future.as_mut().poll(cx);
        if result.is_pending()
            && let Some(report) = report.take()
        {
            report();
        }
        result
    })
    .await
}

pub(super) async fn observe_borrow(
    pool: &AcceptingSendStreamPool,
    dst: &std::path::Path,
) -> anyhow::Result<PooledAcceptedSendStream> {
    let borrow = pool.borrow();
    let Some(observer) = SOURCE_OBSERVER.try_with(Clone::clone).ok().flatten() else {
        return borrow.await;
    };
    let mut stream = on_contention(
        borrow,
        || pool.recv.is_empty(),
        || observer(dst, SourceEvent::WaitStream),
    )
    .await?;
    observer(dst, SourceEvent::AcquireStream);
    stream.observe_release = Some((dst.to_owned(), observer));
    Ok(stream)
}

struct HeaderMutation {
    stream: tokio::io::DuplexStream,
    mutation: Option<Box<dyn FnOnce() -> std::io::Result<()> + Send>>,
}

impl tokio::io::AsyncWrite for HeaderMutation {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.stream).poll_write(context, bytes)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        // the first flush belongs to the file header, after the actual data fd was opened
        if let Some(mutation) = self.mutation.take() {
            mutation()?;
        }
        std::pin::Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        // failure cleanup must discard a stream without awaiting its shutdown
        std::task::Poll::Pending
    }
}

fn settings(dereference: bool) -> common::copy::Settings {
    common::copy::Settings {
        reflink: common::copy_data::ReflinkMode::default(),
        sparse: common::copy_data::SparsePolicy::default(),
        local_copy_handoff: common::copy::LocalCopyHandoff::default(),
        local_copy_buffer_retention_limit: common::copy_data::BufferRetentionLimit::default(),
        dereference,
        fail_early: false,
        overwrite: false,
        overwrite_compare: common::filecmp::MetadataCmpSettings::default(),
        overwrite_filter: None,
        ignore_existing: false,
        chunk_size: 0,
        skip_specials: false,
        remote_copy_buffer_size: 4096,
        filter: None,
        dry_run: None,
        delete: None,
    }
}

#[tokio::test]
async fn dry_run_completes_before_reporting_collected_errors() -> anyhow::Result<()> {
    for dereference in [false, true] {
        for failure in ["none", "descendant", "root"] {
            for acknowledge in [false, true] {
                let source = tempfile::tempdir()?;
                std::fs::write(source.path().join("readable"), "payload")?;
                let unsupported = source.path().join("unsupported");
                let _socket = if failure == "none" {
                    None
                } else {
                    Some(std::os::unix::net::UnixListener::bind(&unsupported)?)
                };
                let source_path = if failure == "root" {
                    unsupported.as_path()
                } else {
                    source.path()
                };
                let destination = source.path().join("preview");
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                let tcp_config = remote::TcpConfig::default();
                let (accepted, peer) = tokio::try_join!(
                    async {
                        remote::accept_tcp_control(&listener, &tcp_config)
                            .await
                            .map_err(anyhow::Error::from)
                    },
                    remote::connect_tcp_control(listener.local_addr()?, &tcp_config),
                )?;
                let settings = settings(dereference);
                let peer_connected = std::sync::atomic::AtomicBool::new(false);
                let source_operation = handle_dry_run_connection(
                    accepted.0.into(),
                    &settings,
                    source_path,
                    &destination,
                    common::config::DryRunMode::Brief,
                    &remote::tls::ControlStreamAcceptor::Plaintext,
                    5,
                    &peer_connected,
                );
                let destination_operation = async {
                    let (mut send, mut receive) = remote::tls::connect_bounded(
                        &remote::tls::StreamConnector::Plaintext,
                        remote::tls::SERVER_NAME_SOURCE,
                        peer,
                        std::time::Duration::from_secs(5),
                        remote::tls::StreamKind::Control,
                        "dry-run test control",
                    )
                    .await?;
                    assert!(matches!(
                        receive
                            .recv_object::<remote::protocol::SourceMessage>()
                            .await?,
                        Some(remote::protocol::SourceMessage::DryRunReady)
                    ));
                    assert!(matches!(
                        receive
                            .recv_object::<remote::protocol::SourceMessage>()
                            .await?,
                        Some(remote::protocol::SourceMessage::DiscoveryComplete {
                            has_root_item: false
                        })
                    ));
                    if acknowledge {
                        send.send_control_message(
                            &remote::protocol::DestinationMessage::DestinationDone,
                        )
                        .await?;
                    }
                    send.close().await?;
                    anyhow::Ok(())
                };
                let (result, peer_result) =
                    tokio::time::timeout(std::time::Duration::from_secs(5), async {
                        tokio::join!(source_operation, destination_operation)
                    })
                    .await?;
                peer_result?;
                if acknowledge {
                    let summary = if failure == "none" {
                        result?.1
                    } else {
                        let error = result
                            .expect_err("an incomplete preview must fail")
                            .downcast::<common::copy::Error>()
                            .expect("preview errors must retain their partial summary");
                        assert!(format!("{:#}", error.source).contains("unsupported"));
                        error.summary
                    };
                    assert_eq!(summary.files_copied, usize::from(failure != "root"));
                    assert_eq!(summary.bytes_copied, if failure == "root" { 0 } else { 7 });
                } else {
                    let error = result.expect_err("control EOF cannot acknowledge a dry run");
                    assert!(
                        format!("{error:#}").contains("DestinationDone"),
                        "{error:#}"
                    );
                }
                assert!(!destination.exists());
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn dry_run_aborts_promptly_when_peer_control_drops_during_slow_preview() -> anyhow::Result<()>
{
    for dereference in [false, true] {
        let source = tempfile::tempdir()?;
        for idx in 0..4 {
            std::fs::write(source.path().join(format!("file-{idx}")), "payload")?;
        }
        let destination = source.path().join("preview");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let tcp_config = remote::TcpConfig::default();
        let (accepted, peer) = tokio::try_join!(
            async {
                remote::accept_tcp_control(&listener, &tcp_config)
                    .await
                    .map_err(anyhow::Error::from)
            },
            remote::connect_tcp_control(listener.local_addr()?, &tcp_config),
        )?;
        let seen_first = Arc::new(tokio::sync::Notify::new());
        let seen_first_for_hook = seen_first.clone();
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hook: DryRunProgressHook = Box::new(move || {
            let n = count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let notify = seen_first_for_hook.clone();
            Box::pin(async move {
                if n == 0 {
                    // signal that one file was already previewed, then stall to simulate a slow
                    // filesystem or huge tree while the tunnel drops
                    notify.notify_one();
                    std::future::pending::<()>().await;
                }
            })
        });
        let settings = settings(dereference);
        let peer_connected = std::sync::atomic::AtomicBool::new(false);
        let source_op = DRY_RUN_PROGRESS_HOOK.scope(
            hook,
            handle_dry_run_connection(
                accepted.0.into(),
                &settings,
                source.path(),
                &destination,
                common::config::DryRunMode::Brief,
                &remote::tls::ControlStreamAcceptor::Plaintext,
                5,
                &peer_connected,
            ),
        );
        let peer_drop = async move {
            let (send, mut receive) = remote::tls::connect_bounded(
                &remote::tls::StreamConnector::Plaintext,
                remote::tls::SERVER_NAME_SOURCE,
                peer,
                std::time::Duration::from_secs(5),
                remote::tls::StreamKind::Control,
                "dry-run drop test control",
            )
            .await
            .unwrap();
            assert!(matches!(
                receive
                    .recv_object::<remote::protocol::SourceMessage>()
                    .await
                    .unwrap(),
                Some(remote::protocol::SourceMessage::DryRunReady)
            ));
            seen_first.notified().await;
            drop((send, receive));
        };
        let started = std::time::Instant::now();
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::join!(source_op, peer_drop)
        })
        .await
        .expect("dry-run must stop promptly when peer drops mid-preview");
        let error = result
            .expect_err("dropped peer control stream must fail dry-run")
            .downcast::<common::copy::Error>()
            .expect("peer loss during dry-run must preserve partial preview summary");
        assert!(
            format!("{:#}", error.source).contains("dry run"),
            "unexpected error: {:#}",
            error.source
        );
        assert_eq!(
            error.summary.files_copied, 1,
            "partial preview summary must retain entries counted before peer loss (dereference={dereference})"
        );
        assert_eq!(error.summary.bytes_copied, 7);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "dry-run took too long to notice peer drop: {:?}",
            started.elapsed()
        );
    }
    Ok(())
}

fn pool(writer: remote::streams::BoxedWrite) -> Arc<AcceptingSendStreamPool> {
    let (send, receive) = async_channel::bounded(1);
    send.try_send(remote::streams::SendStream::new(writer))
        .unwrap();
    Arc::new(AcceptingSendStreamPool {
        recv: receive,
        return_tx: send,
    })
}

async fn send(
    pool: Arc<AcceptingSendStreamPool>,
    path: &std::path::Path,
    settings: &common::copy::Settings,
) -> anyhow::Result<()> {
    let read = if settings.dereference {
        FileRead::Path
    } else {
        let (parent, name) = open_root_parent(path).await?;
        FileRead::Hardened(parent, name)
    };
    let fatal = discovery::Fatal::new(tokio_util::sync::CancellationToken::default());
    let result = send_file_tcp(
        settings,
        remote::protocol::ExtendedMetadataCapture::default(),
        path,
        std::path::Path::new("/destination/file"),
        0,
        true,
        pool,
        &Arc::default(),
        Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        )),
        read,
        &fatal,
    )
    .await;
    match fatal.take() {
        Some(error) => Err(error),
        None => result,
    }
}

struct PayloadRequests {
    header_flushed: bool,
    sizes: Arc<std::sync::Mutex<Vec<usize>>>,
}

impl tokio::io::AsyncWrite for PayloadRequests {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.header_flushed {
            self.sizes.lock().unwrap().push(bytes.len());
        }
        std::task::Poll::Ready(Ok(bytes.len()))
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.header_flushed = true;
        std::task::Poll::Ready(Ok(()))
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn source_adapters_use_configured_file_read_limits() -> anyhow::Result<()> {
    static PROGRESS: std::sync::LazyLock<common::progress::Progress> =
        std::sync::LazyLock::new(common::progress::Progress::new);
    for configured in [
        remote::TcpConfig::default().effective_buffer_size(),
        32 * 1024 * 1024,
    ] {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("larger-than-chunk");
        let size = configured + 17;
        common::filegen::write_file(&PROGRESS, path.clone(), size, 65536, 0).await?;
        for dereference in [false, true] {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let pool = pool(Box::new(PayloadRequests {
                header_flushed: false,
                sizes: requests.clone(),
            }));
            let settings = common::copy::Settings {
                remote_copy_buffer_size: configured,
                ..settings(dereference)
            };
            send(pool.clone(), &path, &settings).await?;
            let requests = requests.lock().unwrap();
            assert_eq!(requests.iter().sum::<usize>(), size);
            assert_eq!(requests.iter().copied().max(), Some(configured));
            assert_eq!(pool.recv.len(), 1);
        }
    }
    Ok(())
}

#[tokio::test]
async fn shrinking_file_discards_its_incomplete_data_frame() -> anyhow::Result<()> {
    static PROGRESS: std::sync::LazyLock<common::progress::Progress> =
        std::sync::LazyLock::new(common::progress::Progress::new);
    let replacement = b"new";
    let file_size = remote::TcpConfig::default().effective_buffer_size() + 1;
    for dereference in [false, true] {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("changing-file");
        common::filegen::write_file(&PROGRESS, path.clone(), file_size, 65536, 0).await?;
        let settings = common::copy::Settings {
            remote_copy_buffer_size: remote::TcpConfig::default().effective_buffer_size(),
            ..settings(dereference)
        };
        let (writer, mut reader) = tokio::io::duplex(4096);
        let pool = pool(Box::new(HeaderMutation {
            stream: writer,
            mutation: Some(Box::new({
                let path = path.clone();
                move || std::fs::write(path, replacement)
            })),
        }));
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            send(pool.clone(), &path, &settings),
        )
        .await?
        .expect_err("a changed payload was reported as a successful file transfer");
        assert!(format!("{error:#}").contains("changing-file"), "{error:#}");
        assert_eq!(
            pool.recv.len(),
            0,
            "a mismatched frame was returned to the pool"
        );
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await?;
        let header_size = u32::from_be_bytes(bytes[..4].try_into()?) as usize;
        let header = remote::streams::RecvStream::new(bytes.as_slice())
            .recv_object::<remote::protocol::File>()
            .await?
            .unwrap();
        assert_eq!(header.size, file_size as u64);
        let payload = &bytes[4 + header_size..];
        assert!(
            payload.len() <= file_size,
            "bytes beyond the header size reached the wire"
        );
        assert_eq!(payload, replacement);
        assert_eq!(
            error
                .root_cause()
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }
    Ok(())
}

#[tokio::test]
async fn growing_file_sends_its_snapshot_length_and_reuses_the_stream() -> anyhow::Result<()> {
    for dereference in [false, true] {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("growing-file");
        std::fs::write(&path, b"original")?;
        let next = temp.path().join("next-file");
        std::fs::write(&next, b"next")?;
        let (writer, reader) = tokio::io::duplex(4096);
        let pool = pool(Box::new(HeaderMutation {
            stream: writer,
            mutation: Some(Box::new({
                let path = path.clone();
                move || std::fs::write(path, b"replacement grows")
            })),
        }));
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            send(pool.clone(), &path, &settings(dereference)),
        )
        .await??;
        assert_eq!(pool.recv.len(), 1);
        send(pool.clone(), &next, &settings(dereference)).await?;
        let mut receive = remote::streams::RecvStream::new(reader);
        for (path, expected) in [(&path, b"replacem".as_slice()), (&next, b"next")] {
            let header = receive
                .recv_object::<remote::protocol::File>()
                .await?
                .unwrap();
            assert_eq!(&header.src, path);
            assert_eq!(header.size, expected.len() as u64);
            let mut bytes = Vec::new();
            receive
                .copy_exact_to_buffered(&mut bytes, header.size, 32)
                .await?;
            assert_eq!(bytes, expected);
        }
    }
    Ok(())
}

#[tokio::test]
async fn size_zero_proc_file_sends_an_empty_frame_and_reuses_the_stream() -> anyhow::Result<()> {
    let path = std::path::Path::new("/proc/self/status");
    assert_eq!(std::fs::metadata(path)?.len(), 0);
    for dereference in [false, true] {
        let temp = tempfile::tempdir()?;
        let next = temp.path().join("next-file");
        std::fs::write(&next, b"next")?;
        let (writer, reader) = tokio::io::duplex(16384);
        let pool = pool(Box::new(writer));
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            send(pool.clone(), path, &settings(dereference)),
        )
        .await??;
        assert_eq!(pool.recv.len(), 1);
        send(pool.clone(), &next, &settings(dereference)).await?;
        let mut receive = remote::streams::RecvStream::new(reader);
        let empty = receive
            .recv_object::<remote::protocol::File>()
            .await?
            .unwrap();
        assert_eq!(empty.src, path);
        assert_eq!(empty.size, 0);
        let following = receive
            .recv_object::<remote::protocol::File>()
            .await?
            .unwrap();
        assert_eq!(following.src, next);
        assert_eq!(following.size, 4);
        let mut bytes = Vec::new();
        receive.copy_exact_to_buffered(&mut bytes, 4, 32).await?;
        assert_eq!(bytes, b"next");
    }
    Ok(())
}

#[tokio::test]
async fn unchanged_files_reuse_one_stream_with_exact_frame_boundaries() -> anyhow::Result<()> {
    for dereference in [false, true] {
        let temp = tempfile::tempdir()?;
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        std::fs::write(&first, b"first payload")?;
        std::fs::write(&second, b"second")?;
        let (writer, reader) = tokio::io::duplex(4096);
        let pool = pool(Box::new(writer));
        send(pool.clone(), &first, &settings(dereference)).await?;
        assert_eq!(pool.recv.len(), 1);
        send(pool.clone(), &second, &settings(dereference)).await?;
        assert_eq!(pool.recv.len(), 1);
        let mut receive = remote::streams::RecvStream::new(reader);
        for (path, expected) in [(&first, b"first payload".as_slice()), (&second, b"second")] {
            let header = receive
                .recv_object::<remote::protocol::File>()
                .await?
                .unwrap();
            assert_eq!(&header.src, path);
            assert_eq!(header.size, expected.len() as u64);
            let mut bytes = Vec::new();
            receive
                .copy_exact_to_buffered(&mut bytes, header.size, 32)
                .await?;
            assert_eq!(bytes, expected);
        }
    }
    Ok(())
}

struct CloseControlOnDrop {
    close_peer: Option<tokio::sync::oneshot::Sender<()>>,
    published: std::sync::mpsc::Receiver<()>,
    panic_on_write: bool,
}

impl tokio::io::AsyncWrite for CloseControlOnDrop {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        assert!(!self.panic_on_write, "original payload writer panic");
        std::task::Poll::Ready(Err(std::io::Error::from_raw_os_error(libc::EIO)))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Pending
    }
}

impl Drop for CloseControlOnDrop {
    fn drop(&mut self) {
        if let Some(close_peer) = self.close_peer.take() {
            let _ = close_peer.send(());
            // another runtime worker processes the peer close before this destructor returns.
            // a timeout panics the test instead of permitting a timing-dependent false pass.
            self.published
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("stream destruction waited without a published fatal cause");
        }
    }
}

async fn payload_failure_precedes_stream_drop(panic_on_write: bool) -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("file");
    std::fs::write(&path, b"payload")?;
    let (close_peer, close_requested) = tokio::sync::oneshot::channel();
    let (published, observed) = std::sync::mpsc::channel();
    let pool = pool(Box::new(CloseControlOnDrop {
        close_peer: Some(close_peer),
        published: observed,
        panic_on_write,
    }));
    let (source_control, peer_control) = tokio::io::duplex(4096);
    let (read, write) = tokio::io::split(source_control);
    let shutdown = PoolShutdownToken::new();
    let fatal = Arc::new(discovery::Fatal::new(shutdown.clone()));
    let source = discovery::run(
        settings(false),
        remote::protocol::ExtendedMetadataCapture::default(),
        remote::protocol::SrcDst {
            src: path.clone(),
            dst: "/destination/file".into(),
        },
        Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(write)),
        )),
        remote::streams::BoxedRecvStream::new(Box::new(read)),
        pool,
        fatal,
        1,
        1,
        common::EndpointAdmission::Disabled,
        common::FilesInFlightSource::Automatic,
        remote::protocol::DirectoryLimits {
            normal: std::num::NonZeroUsize::new(2).unwrap(),
            reserve: std::num::NonZeroUsize::MIN,
        },
        Arc::default(),
    );
    let peer = async move {
        close_requested.await?;
        drop(peer_control);
        shutdown.cancelled().await;
        published.send(())?;
        anyhow::Ok(())
    };
    let (source, peer) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        common::task_scope::scope_tasks(async { tokio::join!(source, peer) }),
    )
    .await?;
    peer?;
    let error = source.expect_err("payload failure must fail the source");
    if panic_on_write {
        assert!(
            format!("{error:#}").contains("original payload writer panic"),
            "{error:#}"
        );
    } else {
        assert_eq!(
            error
                .root_cause()
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::raw_os_error),
            Some(libc::EIO),
            "the control close replaced the original payload error: {error:#}"
        );
        assert!(format!("{error:#}").contains(path.to_str().unwrap()));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn payload_error_is_published_before_stream_drop_closes_control() -> anyhow::Result<()> {
    payload_failure_precedes_stream_drop(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn payload_panic_is_published_before_stream_drop_closes_control() -> anyhow::Result<()> {
    payload_failure_precedes_stream_drop(true).await
}

#[tokio::test]
async fn completion_panic_is_published_before_the_poisoned_stream_drops() -> anyhow::Result<()> {
    use tracing::instrument::WithSubscriber as _;

    struct PanicAtSendFinish;
    impl tracing::Subscriber for PanicAtSendFinish {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, attributes: &tracing::span::Attributes<'_>) -> tracing::Id {
            tracing::Id::from_u64(if attributes.metadata().name() == "source.file.send" {
                1
            } else {
                2
            })
        }
        fn record(&self, span: &tracing::Id, _: &tracing::span::Record<'_>) {
            assert_ne!(span.into_u64(), 1, "original send completion panic");
        }
        fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
        fn event(&self, _: &tracing::Event<'_>) {}
        fn enter(&self, _: &tracing::Id) {}
        fn exit(&self, _: &tracing::Id) {}
    }
    struct ObserveDrop {
        published: PoolShutdownToken,
        observed: Arc<std::sync::atomic::AtomicBool>,
    }
    impl tokio::io::AsyncWrite for ObserveDrop {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            bytes: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Ok(bytes.len()))
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    impl Drop for ObserveDrop {
        fn drop(&mut self) {
            self.observed.store(
                self.published.is_cancelled(),
                std::sync::atomic::Ordering::SeqCst,
            );
        }
    }
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("file");
    std::fs::write(&path, b"payload")?;
    let published = PoolShutdownToken::new();
    let observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fatal = discovery::Fatal::new(published.clone());
    let pool = pool(Box::new(ObserveDrop {
        published,
        observed: observed.clone(),
    }));
    let (parent, name) = open_root_parent(&path).await?;
    let settings = settings(false);
    let errors = Arc::default();
    let send = send_file_tcp(
        &settings,
        remote::protocol::ExtendedMetadataCapture::default(),
        &path,
        std::path::Path::new("/destination/file"),
        0,
        true,
        pool,
        &errors,
        Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        )),
        FileRead::Hardened(parent, name),
        &fatal,
    );
    assert!(
        discovery::supervise(&fatal, send)
            .with_subscriber(PanicAtSendFinish)
            .await
            .is_err()
    );
    let error = fatal.take().expect("completion panic was not published");
    assert!(
        format!("{error:#}").contains("original send completion panic"),
        "{error:#}"
    );
    assert!(
        observed.load(std::sync::atomic::Ordering::SeqCst),
        "stream dropped before completion panic was published"
    );
    Ok(())
}

#[tokio::test]
async fn replacement_after_header_keeps_the_opened_inode() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    for dereference in [false, true] {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("source");
        let held = temp.path().join("held");
        std::fs::write(&path, b"held inode payload")?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640))?;
        let metadata = std::fs::metadata(&path)?;
        let expected = remote::protocol::Metadata::from(&metadata);
        let (writer, reader) = tokio::io::duplex(4096);
        let pool = pool(Box::new(HeaderMutation {
            stream: writer,
            mutation: Some(Box::new({
                let path = path.clone();
                move || {
                    std::fs::rename(&path, held)?;
                    std::fs::write(&path, b"replacement")?;
                    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
                }
            })),
        }));
        send(pool.clone(), &path, &settings(dereference)).await?;
        assert_eq!(pool.recv.len(), 1);
        let mut receive = remote::streams::RecvStream::new(reader);
        let header = receive
            .recv_object::<remote::protocol::File>()
            .await?
            .unwrap();
        assert_eq!(header.size, metadata.len());
        assert_eq!(
            serde_json::to_value(&header.metadata)?,
            serde_json::to_value(&expected)?
        );
        let mut bytes = Vec::new();
        receive
            .copy_exact_to_buffered(&mut bytes, header.size, 4)
            .await?;
        assert_eq!(bytes, b"held inode payload");
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum PayloadBoundary {
    Write,
    Flush,
    FlushError,
}

struct BoundaryWriter {
    boundary: PayloadBoundary,
    flushed_header: bool,
    reached: Option<tokio::sync::oneshot::Sender<()>>,
}

impl tokio::io::AsyncWrite for BoundaryWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.flushed_header && matches!(self.boundary, PayloadBoundary::Write) {
            if let Some(reached) = self.reached.take() {
                let _ = reached.send(());
            }
            return std::task::Poll::Pending;
        }
        std::task::Poll::Ready(Ok(bytes.len()))
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if !self.flushed_header {
            self.flushed_header = true;
            return std::task::Poll::Ready(Ok(()));
        }
        if let Some(reached) = self.reached.take() {
            let _ = reached.send(());
        }
        if matches!(self.boundary, PayloadBoundary::FlushError) {
            std::task::Poll::Ready(Err(std::io::Error::from_raw_os_error(libc::EIO)))
        } else {
            std::task::Poll::Pending
        }
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Pending
    }
}

fn open_payload_descriptors(metadata: &std::fs::Metadata) -> std::io::Result<usize> {
    use std::os::unix::fs::MetadataExt as _;
    let mut count = 0;
    for entry in std::fs::read_dir("/proc/self/fd")? {
        if let Ok(opened) = std::fs::metadata(entry?.path()) {
            count += usize::from(opened.dev() == metadata.dev() && opened.ino() == metadata.ino());
        }
    }
    Ok(count)
}

#[tokio::test]
async fn cancelled_network_write_or_flush_closes_source_and_returns_admission() -> anyhow::Result<()>
{
    const NAME: &str =
        "source::tests::cancelled_network_write_or_flush_closes_source_and_returns_admission";
    struct ResetAdmission;
    impl Drop for ResetAdmission {
        fn drop(&mut self) {
            throttle::set_admission_limits(None);
        }
    }
    if crate::test_process::run_in_child(NAME) {
        return Ok(());
    }
    let _reset = ResetAdmission;
    throttle::set_admission_limits(std::num::NonZeroUsize::new(1));
    for dereference in [false, true] {
        for boundary in [PayloadBoundary::Write, PayloadBoundary::Flush] {
            let temp = tempfile::tempdir()?;
            let path = temp.path().join("held-payload");
            std::fs::write(&path, b"payload")?;
            let metadata = std::fs::metadata(&path)?;
            let (reached, observed) = tokio::sync::oneshot::channel();
            let pool = pool(Box::new(BoundaryWriter {
                boundary,
                flushed_header: false,
                reached: Some(reached),
            }));
            let mut settings = settings(dereference);
            settings.remote_copy_buffer_size = 4;
            let files_before = common::get_progress().files_copied.get();
            let bytes_before = common::get_progress().bytes_copied.get();
            let mut send = Box::pin(send(pool.clone(), &path, &settings));
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    result = &mut send => panic!("send completed before cancellation: {result:?}"),
                    result = observed => result.unwrap(),
                }
            })
            .await?;
            // the first write is nonfinal, so it still needs the reader; the flush does not.
            let expected_open = usize::from(matches!(boundary, PayloadBoundary::Write));
            assert_eq!(open_payload_descriptors(&metadata)?, expected_open);
            assert!(throttle::open_file_permit().now_or_never().is_none());
            drop(send);
            assert_eq!(open_payload_descriptors(&metadata)?, 0);
            assert_eq!(pool.recv.len(), 0, "incomplete stream returned to pool");
            let permit = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                throttle::open_file_permit(),
            )
            .await?;
            drop(permit);
            assert_eq!(common::get_progress().files_copied.get(), files_before);
            assert_eq!(common::get_progress().bytes_copied.get(), bytes_before);
        }
    }
    crate::test_process::completed(NAME);
    Ok(())
}

#[tokio::test]
async fn final_flush_failure_discards_complete_and_empty_frames() -> anyhow::Result<()> {
    for dereference in [false, true] {
        for bytes in [b"payload".as_slice(), b""] {
            let temp = tempfile::tempdir()?;
            let path = temp.path().join("flush-failure");
            std::fs::write(&path, bytes)?;
            let pool = pool(Box::new(BoundaryWriter {
                boundary: PayloadBoundary::FlushError,
                flushed_header: false,
                reached: None,
            }));
            let error = send(pool.clone(), &path, &settings(dereference))
                .await
                .unwrap_err();
            assert_eq!(
                error
                    .root_cause()
                    .downcast_ref::<std::io::Error>()
                    .and_then(std::io::Error::raw_os_error),
                Some(libc::EIO)
            );
            assert!(format!("{error:#}").contains("flush-failure"));
            assert_eq!(pool.recv.len(), 0);
        }
    }
    Ok(())
}

#[tokio::test]
async fn send_file_tcp_respects_sparse_auto_always_and_never() -> anyhow::Result<()> {
    common::task_scope::scope_progress(
        std::sync::Arc::new(common::progress::Progress::new()),
        run_send_file_tcp_sparse_modes(),
    )
    .await
}

async fn run_send_file_tcp_sparse_modes() -> anyhow::Result<()> {
    use std::os::unix::fs::FileExt as _;
    let temp = tempfile::tempdir()?;
    // sparse 8 MiB file with writes at 0 and 4 MiB (leaves 2 MiB-aligned holes even on THP tmpfs)
    let sparse_len: u64 = 8 * 1024 * 1024;
    let sparse_path = temp.path().join("sparse.bin");
    {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&sparse_path)?;
        file.set_len(sparse_len)?;
        file.write_all_at(b"HEAD", 0)?;
        file.write_all_at(b"TAIL", 4 * 1024 * 1024)?;
        file.sync_all()?;
    }
    // dense 32 KiB file with non-zero bytes
    let dense_path = temp.path().join("dense.bin");
    std::fs::write(&dense_path, vec![0x5Au8; 32 * 1024])?;
    // dense 256 KiB all-zero file
    let zeros_len: u64 = 256 * 1024;
    let zeros_path = temp.path().join("zeros.bin");
    std::fs::write(&zeros_path, vec![0u8; zeros_len as usize])?;
    for dereference in [false, true] {
        // 1. sparse file under Auto -> SparseExtents with compact wire bytes
        let (writer, mut reader) = tokio::io::duplex(256 * 1024);
        let p = pool(Box::new(writer));
        let mut s = settings(dereference);
        s.sparse = common::copy_data::SparsePolicy::default();
        s.remote_copy_buffer_size = 64 * 1024;
        let send_fut = send(p.clone(), &sparse_path, &s);
        let read_fut = async {
            let mut buf = Vec::new();
            reader.read_to_end(&mut buf).await?;
            anyhow::Ok(buf)
        };
        let ((), wire) = tokio::try_join!(
            async {
                send_fut.await?;
                // drop pooled stream so reader sees EOF
                let _ = p.recv.recv().await;
                anyhow::Ok(())
            },
            read_fut
        )?;
        assert!(
            wire.len() < 128 * 1024,
            "sparse auto should omit holes (dereference={dereference}), got {} bytes",
            wire.len()
        );
        let mut recv = remote::streams::RecvStream::new(wire.as_slice());
        let header = recv.recv_object::<remote::protocol::File>().await?.unwrap();
        assert_eq!(header.size, sparse_len);
        assert_eq!(
            header.payload_mode,
            remote::protocol::FilePayloadMode::SparseExtents
        );
        recv.drain_sparse_extents(header.size).await?;
        assert!(
            recv.recv_object::<remote::protocol::File>()
                .await?
                .is_none()
        );
        // 2. dense non-zero file under Auto -> Raw
        let (writer, mut reader) = tokio::io::duplex(256 * 1024);
        let p = pool(Box::new(writer));
        let send_fut = send(p.clone(), &dense_path, &s);
        let ((), wire) = tokio::try_join!(
            async {
                send_fut.await?;
                let _ = p.recv.recv().await;
                anyhow::Ok(())
            },
            async {
                let mut buf = Vec::new();
                reader.read_to_end(&mut buf).await?;
                anyhow::Ok(buf)
            }
        )?;
        let mut recv = remote::streams::RecvStream::new(wire.as_slice());
        let header = recv.recv_object::<remote::protocol::File>().await?.unwrap();
        assert_eq!(header.size, 32 * 1024);
        assert_eq!(header.payload_mode, remote::protocol::FilePayloadMode::Raw);
        // 3. sparse file under Never -> Raw with full logical size
        let (writer, mut reader) = tokio::io::duplex(64 * 1024);
        let p = pool(Box::new(writer));
        let mut s_never = settings(dereference);
        s_never.sparse = common::copy_data::SparsePolicy::Never;
        s_never.remote_copy_buffer_size = 64 * 1024;
        let send_fut = send(p.clone(), &sparse_path, &s_never);
        let ((), wire) = tokio::try_join!(
            async {
                send_fut.await?;
                let _ = p.recv.recv().await;
                anyhow::Ok(())
            },
            async {
                let mut buf = Vec::new();
                reader.read_to_end(&mut buf).await?;
                anyhow::Ok(buf)
            }
        )?;
        assert!(wire.len() > sparse_len as usize);
        let mut recv = remote::streams::RecvStream::new(wire.as_slice());
        let header = recv.recv_object::<remote::protocol::File>().await?.unwrap();
        assert_eq!(header.size, sparse_len);
        assert_eq!(header.payload_mode, remote::protocol::FilePayloadMode::Raw);
        // 4. dense all-zero file under Always -> SparseExtents with only 16-byte terminator
        let (writer, mut reader) = tokio::io::duplex(64 * 1024);
        let p = pool(Box::new(writer));
        let mut s_always = settings(dereference);
        s_always.sparse = common::copy_data::SparsePolicy::Always(
            common::copy_data::SparseZeroBlockSize::default(),
        );
        s_always.remote_copy_buffer_size = 64 * 1024;
        let send_fut = send(p.clone(), &zeros_path, &s_always);
        let ((), wire) = tokio::try_join!(
            async {
                send_fut.await?;
                let _ = p.recv.recv().await;
                anyhow::Ok(())
            },
            async {
                let mut buf = Vec::new();
                reader.read_to_end(&mut buf).await?;
                anyhow::Ok(buf)
            }
        )?;
        assert!(
            wire.len() < 4096,
            "sparse always on all-zero file should emit only header + terminator, got {} bytes",
            wire.len()
        );
        let mut recv = remote::streams::RecvStream::new(wire.as_slice());
        let header = recv.recv_object::<remote::protocol::File>().await?.unwrap();
        assert_eq!(header.size, zeros_len);
        assert_eq!(
            header.payload_mode,
            remote::protocol::FilePayloadMode::SparseExtents
        );
        recv.drain_sparse_extents(header.size).await?;
        assert!(
            recv.recv_object::<remote::protocol::File>()
                .await?
                .is_none()
        );
        // 5. sparse file below Auto min_size sends Raw (with full content) while exact boundary
        // min_size == sparse_len still sends SparseExtents
        let (writer, mut reader) = tokio::io::duplex(64 * 1024);
        let p = pool(Box::new(writer));
        let mut s_above = settings(dereference);
        s_above.sparse = common::copy_data::SparsePolicy::Auto(
            common::copy_data::SparseMinSize::new(sparse_len + 1),
        );
        s_above.remote_copy_buffer_size = 64 * 1024;
        let send_fut = send(p.clone(), &sparse_path, &s_above);
        let ((), wire) = tokio::try_join!(
            async {
                send_fut.await?;
                let _ = p.recv.recv().await;
                anyhow::Ok(())
            },
            async {
                let mut buf = Vec::new();
                reader.read_to_end(&mut buf).await?;
                anyhow::Ok(buf)
            }
        )?;
        assert!(wire.len() > sparse_len as usize);
        let mut recv = remote::streams::RecvStream::new(wire.as_slice());
        let header = recv.recv_object::<remote::protocol::File>().await?.unwrap();
        assert_eq!(header.size, sparse_len);
        assert_eq!(header.payload_mode, remote::protocol::FilePayloadMode::Raw);
        let mut raw_body = Vec::new();
        recv.copy_exact_to_buffered(&mut raw_body, header.size, 64 * 1024)
            .await?;
        assert_eq!(raw_body, std::fs::read(&sparse_path)?);
        assert!(
            recv.recv_object::<remote::protocol::File>()
                .await?
                .is_none()
        );
        let (writer, mut reader) = tokio::io::duplex(256 * 1024);
        let p = pool(Box::new(writer));
        let mut s_exact = settings(dereference);
        s_exact.sparse = common::copy_data::SparsePolicy::Auto(
            common::copy_data::SparseMinSize::new(sparse_len),
        );
        s_exact.remote_copy_buffer_size = 64 * 1024;
        let send_fut = send(p.clone(), &sparse_path, &s_exact);
        let ((), wire) = tokio::try_join!(
            async {
                send_fut.await?;
                let _ = p.recv.recv().await;
                anyhow::Ok(())
            },
            async {
                let mut buf = Vec::new();
                reader.read_to_end(&mut buf).await?;
                anyhow::Ok(buf)
            }
        )?;
        assert!(wire.len() < 128 * 1024);
        let mut recv = remote::streams::RecvStream::new(wire.as_slice());
        let header = recv.recv_object::<remote::protocol::File>().await?.unwrap();
        assert_eq!(header.size, sparse_len);
        assert_eq!(
            header.payload_mode,
            remote::protocol::FilePayloadMode::SparseExtents
        );
        recv.drain_sparse_extents(header.size).await?;
        assert!(
            recv.recv_object::<remote::protocol::File>()
                .await?
                .is_none()
        );
    }
    Ok(())
}

#[tokio::test]
async fn data_pool_handshakes_accept_concurrently_without_stalled_peer_blocking()
-> anyhow::Result<()> {
    common::task_scope::scope_tasks(async {
        let tcp_config = remote::TcpConfig {
            conn_timeout_sec: 30,
            ..Default::default()
        };
        let transport = remote::transport::tcp();
        let listener = transport.bind_data(&tcp_config, Some("127.0.0.1")).await?;
        let addr = listener.advertised_addr(Some("127.0.0.1"))?;
        let secret = remote::protocol::SshAuthSecret::generate();
        let peer_auth = remote::protocol::PeerAuth::SshSharedSecret {
            secret: secret.clone(),
        };
        let acceptor = remote::tls::StreamAcceptor::SshAuth(secret);
        let connector = remote::tls::StreamConnector::from_peer_auth(None, &peer_auth, true)?;
        let shutdown = PoolShutdownToken::new();
        let fatal = Arc::new(discovery::Fatal::new(shutdown.clone()));
        let mut tasks = tokio::task::JoinSet::new();
        let pool = AcceptingSendStreamPool::new(
            listener,
            2,
            &tcp_config,
            acceptor,
            shutdown.clone(),
            fatal,
            &mut tasks,
        );
        // first client connects TCP and stalls without sending handshake bytes
        let mut stalled = transport
            .connect_data(addr, tcp_config.network_profile, tcp_config.keepalive_sec)
            .await?;
        // second client must complete its handshake and be borrowable well before the 30s timeout
        let client_stream = transport
            .connect_data(addr, tcp_config.network_profile, tcp_config.keepalive_sec)
            .await?;
        let (_client_connected, borrowed) =
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::try_join!(
                    remote::tls::connect_bounded(
                        &connector,
                        remote::tls::SERVER_NAME_SOURCE,
                        client_stream,
                        std::time::Duration::from_secs(5),
                        remote::tls::StreamKind::Data,
                        "data",
                    ),
                    pool.borrow(),
                )
            })
            .await??;
        drop(borrowed);
        // cancel shutdown BEFORE dropping `pool` so the task exits via the cancellation arm and
        // immediately drops the in-flight stalled handshake instead of waiting `conn_timeout_sec`
        shutdown.cancel();
        while let Some(res) =
            tokio::time::timeout(std::time::Duration::from_secs(5), tasks.join_next()).await?
        {
            res??;
        }
        let mut probe = [0u8; 1];
        let read_result =
            tokio::time::timeout(std::time::Duration::from_secs(5), stalled.read(&mut probe))
                .await?;
        assert!(
            matches!(read_result, Ok(0) | Err(_)),
            "stalled peer socket should be closed promptly on pool shutdown: {read_result:?}"
        );
        drop(pool);
        Ok(())
    })
    .await
}
