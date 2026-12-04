use super::*;

#[test]
fn test_rcpd_type_display() {
    assert_eq!(format!("{}", RcpdType::Source), "source");
    assert_eq!(format!("{}", RcpdType::Destination), "destination");
}

#[test]
fn test_rcpd_type_debug() {
    assert_eq!(format!("{:?}", RcpdType::Source), "Source");
    assert_eq!(format!("{:?}", RcpdType::Destination), "Destination");
}

#[test]
fn dispatch_message_updates_progress_snapshot() {
    let progress = common::progress::SerializableProgress {
        files_copied: 7,
        bytes_copied: 4096,
        ..Default::default()
    };
    dispatch_message(
        common::remote_tracing::TracingMessage::Progress(progress),
        RcpdType::Destination,
    );
    let snapshot = take_progress_snapshot();
    assert_eq!(snapshot.counters[RcpdType::Destination].files_copied, 7);
    assert_eq!(snapshot.counters[RcpdType::Destination].bytes_copied, 4096);
}

#[test]
fn dispatch_message_routes_dry_run_target_without_emitting_remote_trace_event() {
    struct RecordingSubscriber {
        targets: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }
    impl tracing::Subscriber for RecordingSubscriber {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            self.targets
                .lock()
                .unwrap()
                .push(event.metadata().target().to_string());
        }
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    let targets = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = RecordingSubscriber {
        targets: std::sync::Arc::clone(&targets),
    };
    tracing::subscriber::with_default(subscriber, || {
        dispatch_message(
            common::remote_tracing::TracingMessage::Log {
                timestamp: std::time::SystemTime::UNIX_EPOCH,
                level: "INFO".to_string(),
                target: common::DRY_RUN_TARGET.to_string(),
                message: "would remove file \"stale.txt\"".to_string(),
            },
            RcpdType::Destination,
        );
        assert!(
            targets.lock().unwrap().is_empty(),
            "DRY_RUN_TARGET should bypass tracing and print directly to stdout"
        );
        dispatch_message(
            common::remote_tracing::TracingMessage::Log {
                timestamp: std::time::SystemTime::UNIX_EPOCH,
                level: "INFO".to_string(),
                target: "rcp::destination".to_string(),
                message: "regular info log".to_string(),
            },
            RcpdType::Destination,
        );
    });
    assert_eq!(*targets.lock().unwrap(), vec!["remote".to_string()]);
}
