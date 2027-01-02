/// Receiver test settings with overwrite disabled and the production TCP buffer default.
pub(super) fn copy_settings() -> common::copy::Settings {
    common::copy::Settings {
        reflink: common::copy_data::ReflinkMode::default(),
        sparse: common::copy_data::SparsePolicy::default(),
        local_copy_handoff: common::copy::LocalCopyHandoff::default(),
        cache_hints: common::copy_data::CacheHints::default(),
        local_copy_buffer_retention_limit: common::copy_data::BufferRetentionLimit::default(),
        dereference: false,
        fail_early: false,
        overwrite: false,
        overwrite_compare: common::filecmp::MetadataCmpSettings::default(),
        overwrite_filter: None,
        ignore_existing: false,
        chunk_size: 0,
        skip_specials: false,
        remote_copy_buffer_size: remote::TcpConfig::default().effective_buffer_size(),
        filter: None,
        dry_run: None,
        delete: None,
    }
}

pub(super) struct ResetAdmission;

impl Drop for ResetAdmission {
    fn drop(&mut self) {
        throttle::set_admission_limits(None);
    }
}
