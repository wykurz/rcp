//! POSIX filesystem-semantics integration tests across real mounted filesystems.
//!
//! Runs on the host's default filesystem during ordinary `just test` and under each profile of
//! `scripts/with-fs.sh` (`btrfs`, `btrfs-noacl`, `btrfs-compress`, `xfs`, `ext4`, `tmpfs`,
//! `overlayfs`, `fuse`, `nfs3`, `nfs42`). Tests never silently skip when a filesystem lacks a
//! capability: each [`FsProfile`] declares its expected kernel contract and positively asserts
//! either preservation or fail-closed error behavior.

#[path = "support/acl.rs"]
mod acl;

use std::collections::BTreeSet;
use std::ffi::{CString, OsString};
use std::num::NonZeroUsize;
use std::os::fd::AsRawFd as _;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

static PROGRESS: std::sync::LazyLock<common::progress::Progress> =
    std::sync::LazyLock::new(common::progress::Progress::new);

// <linux/fiemap.h> UAPI layout and ioctl code (`_IOWR('f', 11, struct fiemap)`).
const FS_IOC_FIEMAP: libc::Ioctl = 0xC020_660Bu32 as libc::Ioctl;
const FIEMAP_FLAG_SYNC: u32 = 0x0000_0001;
const FIEMAP_EXTENT_UNKNOWN: u32 = 0x0000_0002;
const FIEMAP_EXTENT_ENCODED: u32 = 0x0000_0008;
const FIEMAP_EXTENT_SHARED: u32 = 0x0000_2000;
const FIEMAP_MAX_EXTENTS: usize = 32;

#[repr(C)]
#[derive(Clone, Copy, Default)]
#[expect(
    clippy::struct_field_names,
    reason = "matches Linux kernel struct fiemap_extent field names"
)]
struct FiemapExtent {
    fe_logical: u64,
    fe_physical: u64,
    fe_length: u64,
    fe_reserved64: [u64; 2],
    fe_flags: u32,
    fe_reserved: [u32; 3],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
#[expect(
    clippy::struct_field_names,
    reason = "matches Linux kernel struct fiemap field names"
)]
struct FiemapHeader {
    fm_start: u64,
    fm_length: u64,
    fm_flags: u32,
    fm_mapped_extents: u32,
    fm_extent_count: u32,
    fm_reserved: u32,
}

#[repr(C)]
struct FiemapRequest {
    header: FiemapHeader,
    extents: [FiemapExtent; FIEMAP_MAX_EXTENTS],
}

const _: () = {
    assert!(std::mem::size_of::<FiemapHeader>() == 32);
    assert!(std::mem::size_of::<FiemapExtent>() == 56);
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FsProfile {
    Default,
    Btrfs,
    BtrfsNoAcl,
    BtrfsCompress,
    Xfs,
    Ext4,
    Tmpfs,
    Overlayfs,
    Fuse,
    Nfs3,
    Nfs42,
}

impl FsProfile {
    fn from_env() -> Self {
        match std::env::var("RCP_TEST_FS_PROFILE").ok().as_deref() {
            None | Some("") => Self::Default,
            Some("btrfs") => Self::Btrfs,
            Some("btrfs-noacl") => Self::BtrfsNoAcl,
            Some("btrfs-compress") => Self::BtrfsCompress,
            Some("xfs") => Self::Xfs,
            Some("ext4") => Self::Ext4,
            Some("tmpfs") => Self::Tmpfs,
            Some("overlayfs") => Self::Overlayfs,
            Some("fuse") => Self::Fuse,
            Some("nfs3") => Self::Nfs3,
            Some("nfs42") => Self::Nfs42,
            Some(other) => panic!("unknown RCP_TEST_FS_PROFILE: {other:?}"),
        }
    }
    fn supports_posix_acl(self) -> bool {
        matches!(
            self,
            Self::Default
                | Self::Btrfs
                | Self::BtrfsCompress
                | Self::Xfs
                | Self::Ext4
                | Self::Tmpfs
                | Self::Overlayfs
                | Self::Nfs3
        )
    }
    fn supports_reflink(self) -> bool {
        matches!(
            self,
            Self::Btrfs | Self::BtrfsNoAcl | Self::BtrfsCompress | Self::Xfs
        )
    }
    fn supports_sparse_blocks(self) -> bool {
        // FUSE test profile rejects SEEK_DATA with EOPNOTSUPP; NFSv3 lacks the SEEK RPC (added in
        // NFSv4.2) so generic_file_llseek reports the whole file as one data extent
        !matches!(self, Self::Fuse | Self::Nfs3)
    }
    fn is_compressed(self) -> bool {
        matches!(self, Self::BtrfsCompress)
    }
}

fn run_rcp(args: &[&str]) -> std::process::Output {
    std::process::Command::new(assert_cmd::cargo::cargo_bin("rcp"))
        .args(args)
        .output()
        .expect("spawning rcp failed")
}

fn run_rcp_ok(args: &[&str]) -> std::process::Output {
    let output = run_rcp(args);
    assert!(
        output.status.success(),
        "rcp {args:?} failed ({}):\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn read_fiemap_extents(path: &Path) -> Vec<FiemapExtent> {
    let file = std::fs::File::open(path).expect("opening file for FIEMAP failed");
    let mut req = FiemapRequest {
        header: FiemapHeader {
            fm_start: 0,
            fm_length: u64::MAX,
            fm_flags: FIEMAP_FLAG_SYNC,
            fm_mapped_extents: 0,
            fm_extent_count: FIEMAP_MAX_EXTENTS as u32,
            fm_reserved: 0,
        },
        extents: [FiemapExtent::default(); FIEMAP_MAX_EXTENTS],
    };
    // SAFETY: `req` matches the kernel `struct fiemap` header followed by `fm_extent_count` entries.
    let rc = unsafe { libc::ioctl(file.as_raw_fd(), FS_IOC_FIEMAP, &raw mut req) };
    assert_eq!(
        rc,
        0,
        "FS_IOC_FIEMAP on {} failed: {}",
        path.display(),
        std::io::Error::last_os_error()
    );
    let count = (req.header.fm_mapped_extents as usize).min(FIEMAP_MAX_EXTENTS);
    req.extents[..count].to_vec()
}

fn set_symlink_mtime(path: &Path, secs: i64, nsecs: i64) {
    let cpath = CString::new(path.as_os_str().as_bytes()).expect("path has no interior NUL");
    let times = [
        libc::timespec {
            tv_sec: secs,
            tv_nsec: nsecs,
        },
        libc::timespec {
            tv_sec: secs,
            tv_nsec: nsecs,
        },
    ];
    // SAFETY: `cpath` is NUL-terminated and `times` points to 2 valid timespecs.
    let rc = unsafe {
        libc::utimensat(
            libc::AT_FDCWD,
            cpath.as_ptr(),
            times.as_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    assert_eq!(
        rc,
        0,
        "utimensat(AT_SYMLINK_NOFOLLOW) on {} failed: {}",
        path.display(),
        std::io::Error::last_os_error()
    );
}

fn write_sparse_pattern(path: &Path) -> Vec<u8> {
    use std::io::{Seek as _, SeekFrom, Write as _};
    let mib = 1024 * 1024;
    let first: Vec<u8> = (0..mib).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
    let second: Vec<u8> = (0..mib).map(|i| ((i * 17 + 53) & 0xff) as u8).collect();
    let mut file = std::fs::File::create(path).expect("creating sparse file failed");
    file.write_all(&first).expect("writing first extent failed");
    // leave a full 2 MiB-aligned interior hole ([2..4 MiB)) and a 2 MiB-aligned trailing hole
    // ([6..8 MiB)) so holes stay unallocated even on 2 MiB hugepage tmpfs and XFS
    file.seek(SeekFrom::Start((4 * mib) as u64))
        .expect("seeking past interior hole failed");
    file.write_all(&second)
        .expect("writing second extent failed");
    file.set_len((8 * mib) as u64)
        .expect("setting sparse logical length failed");
    file.sync_all().expect("syncing sparse file failed");
    let mut expected = Vec::with_capacity(8 * mib);
    expected.extend_from_slice(&first);
    expected.resize(4 * mib, 0);
    expected.extend_from_slice(&second);
    expected.resize(8 * mib, 0);
    expected
}

fn base_copy_settings() -> common::copy::Settings {
    common::copy::Settings {
        reflink: common::copy_data::ReflinkMode::default(),
        sparse: common::copy_data::SparsePolicy::default(),
        local_copy_handoff: common::copy::LocalCopyHandoff::default(),
        local_copy_buffer_retention_limit: common::copy_data::BufferRetentionLimit::default(),
        dereference: false,
        fail_early: false,
        overwrite: true,
        overwrite_compare: common::filecmp::MetadataCmpSettings::default(),
        overwrite_filter: None,
        ignore_existing: false,
        chunk_size: 0,
        skip_specials: false,
        remote_copy_buffer_size: 0,
        filter: None,
        dry_run: None,
        delete: None,
    }
}

fn verify_tree_equal_with_rcmp(src: &Path, dst: &Path) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("building runtime failed");
    rt.block_on(async {
        let log = common::cmp::LogWriter::new(None, false, common::OutputFormat::Text)
            .await
            .expect("creating LogWriter failed");
        let settings = common::cmp::Settings {
            compare: enum_map::enum_map! {
                common::cmp::ObjType::File => common::filecmp::MetadataCmpSettings {
                    uid: true,
                    gid: true,
                    mode: true,
                    size: true,
                    mtime: true,
                    ctime: false,
                    content: false,
                },
                common::cmp::ObjType::Dir => common::filecmp::MetadataCmpSettings {
                    uid: true,
                    gid: true,
                    mode: true,
                    size: false,
                    mtime: true,
                    ctime: false,
                    content: false,
                },
                common::cmp::ObjType::Symlink => common::filecmp::MetadataCmpSettings {
                    uid: true,
                    gid: true,
                    mode: false,
                    size: false,
                    mtime: true,
                    ctime: false,
                    content: false,
                },
                common::cmp::ObjType::Other => common::filecmp::MetadataCmpSettings {
                    uid: false,
                    gid: false,
                    mode: false,
                    size: false,
                    mtime: false,
                    ctime: false,
                    content: false,
                },
            },
            fail_early: true,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            filter: None,
            chunk_size: 0,
        };
        let summary = common::cmp::cmp(&PROGRESS, src, dst, &log, &settings)
            .await
            .expect("rcmp failed");
        for (_obj, results) in summary.mismatch {
            assert_eq!(
                results[common::cmp::CompareResult::Different],
                0,
                "unexpected differences between {} and {}: {:?}",
                src.display(),
                dst.display(),
                summary.mismatch
            );
            assert_eq!(
                results[common::cmp::CompareResult::SrcMissing],
                0,
                "unexpected src_missing between {} and {}: {:?}",
                src.display(),
                dst.display(),
                summary.mismatch
            );
            assert_eq!(
                results[common::cmp::CompareResult::DstMissing],
                0,
                "unexpected dst_missing between {} and {}: {:?}",
                src.display(),
                dst.display(),
                summary.mismatch
            );
        }
    });
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn preserves_metadata_ordering_special_bits_and_symlinks() {
    let profile = FsProfile::from_env();
    let tmp = tempfile::tempdir().expect("creating tempdir failed");
    let src = tmp.path().join("src");
    let dst_preserved = tmp.path().join("dst-preserved");
    let dst_default = tmp.path().join("dst-default");
    std::fs::create_dir(&src).expect("creating src dir failed");
    let suid_file = src.join("suid.bin");
    let sgid_file = src.join("sgid.bin");
    let sticky_dir = src.join("sticky-dir");
    let target_file = src.join("target.txt");
    let link_path = src.join("link.txt");
    std::fs::write(&suid_file, b"setuid payload").expect("writing suid file failed");
    std::fs::write(&sgid_file, b"setgid payload").expect("writing sgid file failed");
    std::fs::write(&target_file, b"symlink target").expect("writing target failed");
    std::fs::create_dir(&sticky_dir).expect("creating sticky dir failed");
    std::fs::write(sticky_dir.join("inner.txt"), b"inside sticky").expect("writing inner failed");
    std::os::unix::fs::symlink("target.txt", &link_path).expect("creating symlink failed");
    // apply special bits and explicit sub-second timestamps
    std::fs::set_permissions(&suid_file, std::fs::Permissions::from_mode(0o4755))
        .expect("setting setuid failed");
    std::fs::set_permissions(&sgid_file, std::fs::Permissions::from_mode(0o2755))
        .expect("setting setgid failed");
    std::fs::set_permissions(&sticky_dir, std::fs::Permissions::from_mode(0o3755))
        .expect("setting setgid+sticky on dir failed");
    let file_ts = filetime::FileTime::from_unix_time(1_700_000_123, 456_789_000);
    let target_ts = filetime::FileTime::from_unix_time(1_700_000_200, 111_222_000);
    filetime::set_file_mtime(&suid_file, file_ts).expect("setting suid mtime failed");
    filetime::set_file_mtime(&target_file, target_ts).expect("setting target mtime failed");
    set_symlink_mtime(&link_path, 1_700_000_333, 654_321_000);
    // --preserve-settings=all must run fchown BEFORE fchmod so setuid/setgid survive on every FS
    run_rcp_ok(&[
        "--preserve-settings=all",
        src.to_str().unwrap(),
        dst_preserved.to_str().unwrap(),
    ]);
    assert_eq!(
        std::fs::metadata(dst_preserved.join("suid.bin"))
            .unwrap()
            .mode()
            & 0o7777,
        0o4755,
        "setuid lost under --preserve-settings=all on {profile:?}"
    );
    assert_eq!(
        std::fs::metadata(dst_preserved.join("sgid.bin"))
            .unwrap()
            .mode()
            & 0o7777,
        0o2755,
        "setgid lost under --preserve-settings=all on {profile:?}"
    );
    assert_eq!(
        std::fs::metadata(dst_preserved.join("sticky-dir"))
            .unwrap()
            .mode()
            & 0o7777,
        0o3755,
        "setgid+sticky lost on directory under --preserve-settings=all on {profile:?}"
    );
    let dst_suid_meta = std::fs::metadata(dst_preserved.join("suid.bin")).unwrap();
    assert_eq!(dst_suid_meta.mtime(), 1_700_000_123);
    assert_eq!(dst_suid_meta.mtime_nsec(), 456_789_000);
    // symlink utimensat(AT_EMPTY_PATH) must preserve link mtime without touching target's mtime
    let dst_link_meta = std::fs::symlink_metadata(dst_preserved.join("link.txt")).unwrap();
    let dst_target_meta = std::fs::metadata(dst_preserved.join("target.txt")).unwrap();
    assert_eq!(dst_link_meta.mtime(), 1_700_000_333);
    assert_eq!(dst_link_meta.mtime_nsec(), 654_321_000);
    assert_eq!(dst_target_meta.mtime(), 1_700_000_200);
    assert_eq!(dst_target_meta.mtime_nsec(), 111_222_000);
    verify_tree_equal_with_rcmp(&src, &dst_preserved);
    // default copy (no preserve) strips special bits
    run_rcp_ok(&[src.to_str().unwrap(), dst_default.to_str().unwrap()]);
    assert_eq!(
        std::fs::metadata(dst_default.join("suid.bin"))
            .unwrap()
            .mode()
            & 0o7000,
        0,
        "default copy must strip setuid on {profile:?}"
    );
    assert_eq!(
        std::fs::metadata(dst_default.join("sticky-dir"))
            .unwrap()
            .mode()
            & 0o7000,
        0,
        "default copy must strip special bits on directory on {profile:?}"
    );
    // rchm with --no-setid clears setuid/setgid on preserved copy while leaving symlink intact
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("building runtime failed");
    rt.block_on(async {
        let settings = common::chmod::Settings {
            mode: common::chmod::parse_mode_dsl("a+r").expect("valid mode DSL"),
            owner: common::chmod::OwnerProgram::default(),
            group: common::chmod::OwnerProgram::default(),
            no_setid: true,
            fail_early: true,
            defer_dir_changes: false,
            filter: None,
            time_filter: None,
            dry_run: None,
        };
        common::chmod::chmod(&PROGRESS, &dst_preserved, &settings)
            .await
            .expect("rchm --no-setid failed");
    });
    assert_eq!(
        std::fs::metadata(dst_preserved.join("suid.bin"))
            .unwrap()
            .mode()
            & 0o7777,
        0o0755
    );
    assert_eq!(
        std::fs::metadata(dst_preserved.join("sgid.bin"))
            .unwrap()
            .mode()
            & 0o7777,
        0o0755
    );
    // sticky bit is not setuid/setgid and must remain on the directory
    assert_eq!(
        std::fs::metadata(dst_preserved.join("sticky-dir"))
            .unwrap()
            .mode()
            & 0o7777,
        0o1755
    );
}

#[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
#[test]
fn preserves_or_fails_closed_on_posix_acls_per_filesystem() {
    let profile = FsProfile::from_env();
    let tmp = tempfile::tempdir().expect("creating tempdir failed");
    if profile.supports_posix_acl() {
        let src_dir = tmp.path().join("acl-src");
        std::fs::create_dir(&src_dir).expect("creating acl-src failed");
        let guarded = src_dir.join("guarded.bin");
        let plain = src_dir.join("plain.txt");
        std::fs::write(&guarded, b"guarded").expect("writing guarded file failed");
        std::fs::write(&plain, b"plain").expect("writing plain file failed");
        // combine setgid with a denying access ACL: fsetxattr must preserve 0o2000 while setting MASK
        std::fs::set_permissions(&guarded, std::fs::Permissions::from_mode(0o2755))
            .expect("setting setgid failed");
        let deny = acl::denying_acl();
        let grant = acl::granting_acl();
        acl::set_acl(&guarded, acl::ACL_ACCESS, &deny);
        acl::set_acl(&src_dir, acl::ACL_ACCESS, &deny);
        acl::set_acl(&src_dir, acl::ACL_DEFAULT, &grant);
        // pre-create destination parent with a granting default ACL to verify clearing on `plain`
        let dst_parent = tmp.path().join("inheriting-parent");
        std::fs::create_dir(&dst_parent).expect("creating inheriting-parent failed");
        acl::set_acl(&dst_parent, acl::ACL_DEFAULT, &grant);
        let dst_under_default = dst_parent.join("copied");
        run_rcp_ok(&[
            "--preserve-settings=all+acl",
            src_dir.to_str().unwrap(),
            dst_under_default.to_str().unwrap(),
        ]);
        assert_eq!(
            acl::get_acl(&dst_under_default.join("guarded.bin"), acl::ACL_ACCESS).as_deref(),
            Some(deny.as_slice()),
            "file access ACL not preserved on {profile:?}"
        );
        assert_eq!(
            std::fs::metadata(dst_under_default.join("guarded.bin"))
                .unwrap()
                .mode()
                & 0o7777,
            0o2755,
            "setgid bit + ACL mask must survive together on {profile:?}"
        );
        assert_eq!(
            acl::get_acl(&dst_under_default.join("plain.txt"), acl::ACL_ACCESS),
            None,
            "inherited default ACL was not cleared on ACL-less file on {profile:?}"
        );
        assert_eq!(
            acl::get_acl(&dst_under_default, acl::ACL_ACCESS).as_deref(),
            Some(deny.as_slice())
        );
        assert_eq!(
            acl::get_acl(&dst_under_default, acl::ACL_DEFAULT).as_deref(),
            Some(grant.as_slice())
        );
        // --require-toctou-safe without all+acl must still contain destination default-ACL inheritance
        let plain_src = tmp.path().join("plain-tree");
        std::fs::create_dir(&plain_src).expect("creating plain-tree failed");
        std::fs::write(plain_src.join("child.txt"), b"contained").expect("writing child failed");
        let strict_dst = dst_parent.join("strict-dst");
        run_rcp_ok(&[
            "--require-toctou-safe",
            plain_src.to_str().unwrap(),
            strict_dst.to_str().unwrap(),
        ]);
        assert_eq!(
            acl::get_acl(&strict_dst, acl::ACL_DEFAULT),
            None,
            "--require-toctou-safe must strip inherited default ACL on {profile:?}"
        );
        assert_eq!(
            acl::get_acl(&strict_dst.join("child.txt"), acl::ACL_ACCESS),
            None,
            "--require-toctou-safe child must not inherit parent default ACL on {profile:?}"
        );
    } else {
        // verify the mount truly rejects POSIX ACL writes with EOPNOTSUPP
        let probe = tmp.path().join("acl-probe");
        std::fs::write(&probe, b"probe").expect("writing probe failed");
        let cpath = CString::new(probe.as_os_str().as_bytes()).unwrap();
        let deny = acl::denying_acl();
        // SAFETY: `cpath` and `ACL_ACCESS` are NUL-terminated; `deny` has `deny.len()` bytes.
        let rc = unsafe {
            libc::setxattr(
                cpath.as_ptr(),
                acl::ACL_ACCESS.as_ptr(),
                deny.as_ptr().cast(),
                deny.len(),
                0,
            )
        };
        assert_eq!(rc, -1, "expected setxattr to fail on non-ACL {profile:?}");
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EOPNOTSUPP),
            "expected EOPNOTSUPP on non-ACL {profile:?}"
        );
        // copying an ACL-less tree with --preserve-settings=all+acl or --require-toctou-safe must
        // succeed because fremovexattr returning EOPNOTSUPP proves nothing could have widened
        let plain_src = tmp.path().join("plain-src");
        let plain_dst = tmp.path().join("plain-dst");
        std::fs::create_dir(&plain_src).expect("creating plain-src failed");
        std::fs::write(plain_src.join("ok.txt"), b"no acl").expect("writing ok.txt failed");
        run_rcp_ok(&[
            "--preserve-settings=all+acl",
            "--require-toctou-safe",
            plain_src.to_str().unwrap(),
            plain_dst.to_str().unwrap(),
        ]);
        assert_eq!(std::fs::read(plain_dst.join("ok.txt")).unwrap(), b"no acl");
        // copying a source file carrying a denying ACL (staged on host /tmp) onto a non-ACL
        // filesystem with all+acl MUST fail closed and keep the destination at 0o600
        let host_tmp = tempfile::tempdir_in("/tmp").expect("creating host /tmp dir failed");
        let acl_src_file = host_tmp.path().join("secret.txt");
        std::fs::write(&acl_src_file, b"restricted").expect("writing secret.txt failed");
        std::fs::set_permissions(&acl_src_file, std::fs::Permissions::from_mode(0o755))
            .expect("chmod secret.txt failed");
        acl::set_acl(&acl_src_file, acl::ACL_ACCESS, &deny);
        let acl_dst_file = tmp.path().join("secret-dst.txt");
        let output = run_rcp(&[
            "--preserve-settings=all+acl",
            acl_src_file.to_str().unwrap(),
            acl_dst_file.to_str().unwrap(),
        ]);
        // drop host `/tmp` staging dir before asserting so panic=abort cannot leak it
        drop(host_tmp);
        assert!(
            !output.status.success(),
            "copying an ACL-bearing file to non-ACL {profile:?} with all+acl must fail closed"
        );
        let combined = format!(
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let expected_os_err = std::io::Error::from_raw_os_error(libc::EOPNOTSUPP).to_string();
        assert!(
            combined.contains(&expected_os_err)
                || combined.to_ascii_lowercase().contains("not supported"),
            "expected EOPNOTSUPP diagnostic ({expected_os_err:?}) on {profile:?}, got:\n{combined}"
        );
        // destination must never widen to 0o755 when fsetxattr failed
        let dst_mode = std::fs::metadata(&acl_dst_file).unwrap().mode() & 0o7777;
        assert_eq!(
            dst_mode,
            common::safedir::DST_FILE_CREATE_MODE,
            "failed ACL write on {profile:?} widened destination mode to {dst_mode:#o}"
        );
    }
}

#[test]
fn reflink_and_sparse_copy_match_filesystem_capabilities() {
    use std::io::{Read as _, Write as _};
    let profile = FsProfile::from_env();
    let tmp = tempfile::tempdir().expect("creating tempdir failed");
    let dense_src = tmp.path().join("dense.bin");
    let dense_data: Vec<u8> = (0..(2 * 1024 * 1024))
        .map(|i| ((i * 29 + 11) & 0xff) as u8)
        .collect();
    {
        let mut f = std::fs::File::create(&dense_src).expect("creating dense file failed");
        f.write_all(&dense_data).expect("writing dense file failed");
        f.sync_all().expect("syncing dense file failed");
    }
    if profile.is_compressed() {
        // prove the Btrfs mount actually wrote zstd-compressed (FIEMAP_EXTENT_ENCODED) extents,
        // and verify probe_initial_sparse_extent classifies compressed dense data as Dense and
        // rewinds the cursor back to 0 (note: Btrfs reports uncompressed logical bytes in
        // st_blocks, unlike ZFS; reduced-st_blocks probing is covered by fuse_fault_injection)
        let dense_len = dense_data.len() as u64;
        let encoded_extents = read_fiemap_extents(&dense_src);
        assert!(
            encoded_extents
                .iter()
                .any(|e| (e.fe_flags & FIEMAP_EXTENT_ENCODED) != 0),
            "expected FIEMAP_EXTENT_ENCODED compressed extents on {profile:?}, got {} extents",
            encoded_extents.len()
        );
        let mut f = std::fs::File::open(&dense_src).expect("opening compressed dense file failed");
        assert_eq!(
            common::copy_data::probe_initial_sparse_extent(&f, dense_len).unwrap(),
            common::copy_data::InitialSparseProbe::Dense,
            "compressed dense file on {profile:?} must probe as Dense"
        );
        let mut read_back = Vec::new();
        #[expect(
            clippy::verbose_file_reads,
            reason = "must read from the already-open file handle to verify cursor rewind to offset 0"
        )]
        f.read_to_end(&mut read_back)
            .expect("reading compressed dense file after probe failed");
        assert_eq!(
            read_back, dense_data,
            "probe_initial_sparse_extent returning Dense must rewind cursor to 0 on {profile:?}"
        );
    }
    let sparse_src = tmp.path().join("sparse.bin");
    let sparse_expected = write_sparse_pattern(&sparse_src);
    if profile == FsProfile::Fuse {
        // prove the FUSE fixture actually returns EOPNOTSUPP on SEEK_DATA (tier-3 dense fallback)
        let f = std::fs::File::open(&sparse_src).expect("opening sparse on FUSE failed");
        // SAFETY: `f` is a valid open file descriptor.
        let off = unsafe { libc::lseek(f.as_raw_fd(), 0, libc::SEEK_DATA) };
        assert_eq!(off, -1, "expected FUSE SEEK_DATA to fail");
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EOPNOTSUPP),
            "expected EOPNOTSUPP from FUSE SEEK_DATA"
        );
    } else if profile == FsProfile::Nfs3 {
        // NFSv3 has no SEEK RPC: Linux generic_file_llseek reports SEEK_HOLE at EOF (dense copy)
        let f = std::fs::File::open(&sparse_src).expect("opening sparse on NFSv3 failed");
        // SAFETY: `f` is a valid open file descriptor.
        let hole_off = unsafe { libc::lseek(f.as_raw_fd(), 0, libc::SEEK_HOLE) };
        assert_eq!(
            hole_off,
            sparse_expected.len() as libc::off_t,
            "expected NFSv3 SEEK_HOLE(0) to report EOF"
        );
    }
    let dense_auto = tmp.path().join("dense-auto.bin");
    let dense_never = tmp.path().join("dense-never.bin");
    let sparse_auto = tmp.path().join("sparse-auto.bin");
    let sparse_never = tmp.path().join("sparse-never.bin");
    run_rcp_ok(&[
        "--reflink=auto",
        dense_src.to_str().unwrap(),
        dense_auto.to_str().unwrap(),
    ]);
    run_rcp_ok(&[
        "--reflink=never",
        dense_src.to_str().unwrap(),
        dense_never.to_str().unwrap(),
    ]);
    run_rcp_ok(&[
        "--reflink=auto",
        sparse_src.to_str().unwrap(),
        sparse_auto.to_str().unwrap(),
    ]);
    run_rcp_ok(&[
        "--reflink=never",
        sparse_src.to_str().unwrap(),
        sparse_never.to_str().unwrap(),
    ]);
    assert_eq!(std::fs::read(&dense_auto).unwrap(), dense_data);
    assert_eq!(std::fs::read(&dense_never).unwrap(), dense_data);
    assert_eq!(std::fs::read(&sparse_auto).unwrap(), sparse_expected);
    assert_eq!(std::fs::read(&sparse_never).unwrap(), sparse_expected);
    if profile.supports_reflink() {
        let src_extents = read_fiemap_extents(&dense_src);
        let auto_extents = read_fiemap_extents(&dense_auto);
        let never_extents = read_fiemap_extents(&dense_never);
        assert!(!src_extents.is_empty(), "source must have mapped extents");
        assert!(
            !auto_extents.is_empty(),
            "reflink=auto destination must have mapped extents"
        );
        let src_physical: BTreeSet<u64> = src_extents
            .iter()
            .filter(|e| (e.fe_flags & FIEMAP_EXTENT_UNKNOWN) == 0)
            .map(|e| e.fe_physical)
            .collect();
        assert!(
            !src_physical.is_empty(),
            "source must have resolved physical extents on {profile:?}"
        );
        let auto_shared = auto_extents.iter().any(|e| {
            (e.fe_flags & FIEMAP_EXTENT_UNKNOWN) == 0
                && (e.fe_flags & FIEMAP_EXTENT_SHARED) != 0
                && src_physical.contains(&e.fe_physical)
        });
        assert!(
            auto_shared,
            "expected shared physical extents via reflink on {profile:?}"
        );
        let never_shared = never_extents.iter().any(|e| {
            (e.fe_flags & FIEMAP_EXTENT_UNKNOWN) == 0 && src_physical.contains(&e.fe_physical)
        });
        assert!(
            !never_shared,
            "--reflink=never unexpectedly shared physical extents on {profile:?}"
        );
    }
    if profile.supports_sparse_blocks() {
        let sparse_len = sparse_expected.len() as u64;
        let src_blocks = std::fs::metadata(&sparse_src).unwrap().blocks();
        let never_meta = std::fs::metadata(&sparse_never).unwrap();
        // logical size is 8 MiB with 2 MiB of data and two 2 MiB-aligned holes; even under 2 MiB
        // hugepage tmpfs or XFS speculative preallocation, allocated space stays well below 6 MiB
        let sparse_ceiling = 6 * 1024 * 1024;
        assert!(
            src_blocks * 512 < sparse_ceiling,
            "sparse fixture was not sparse on {profile:?} ({} bytes allocated)",
            src_blocks * 512
        );
        assert!(
            never_meta.blocks() * 512 < sparse_ceiling,
            "--reflink=never did not preserve sparse holes on {profile:?} ({} bytes allocated)",
            never_meta.blocks() * 512
        );
        assert!(
            matches!(
                common::copy_data::probe_initial_sparse_extent(
                    &std::fs::File::open(&sparse_never).unwrap(),
                    sparse_len
                )
                .unwrap(),
                common::copy_data::InitialSparseProbe::Sparse(_)
            ),
            "--reflink=never destination has no kernel holes on {profile:?}"
        );
        if profile.is_compressed() {
            assert_eq!(
                common::copy_data::probe_initial_sparse_extent(
                    &std::fs::File::open(&dense_never).unwrap(),
                    dense_data.len() as u64
                )
                .unwrap(),
                common::copy_data::InitialSparseProbe::Dense,
                "--reflink=never copy of compressed dense file must stay Dense on {profile:?}"
            );
        }
        // --sparse-min-size above the file size skips SEEK_DATA/SEEK_HOLE and copies densely
        let sparse_min_size = tmp.path().join("sparse-min-size.bin");
        run_rcp_ok(&[
            "--reflink=never",
            "--sparse=auto",
            "--sparse-min-size=16MiB",
            sparse_src.to_str().unwrap(),
            sparse_min_size.to_str().unwrap(),
        ]);
        assert_eq!(std::fs::read(&sparse_min_size).unwrap(), sparse_expected);
        assert_eq!(
            common::copy_data::probe_initial_sparse_extent(
                &std::fs::File::open(&sparse_min_size).unwrap(),
                sparse_len
            )
            .unwrap(),
            common::copy_data::InitialSparseProbe::Dense,
            "--sparse-min-size=16MiB should copy 8 MiB sparse file densely on {profile:?}"
        );
        if profile.supports_reflink() {
            let auto_meta = std::fs::metadata(&sparse_auto).unwrap();
            assert!(
                auto_meta.blocks() * 512 < sparse_ceiling,
                "--reflink=auto did not preserve sparse holes on {profile:?} ({} bytes allocated)",
                auto_meta.blocks() * 512
            );
        }
    }
}

#[tokio::test]
async fn directory_enumeration_cutoffs_nonseekable_and_delete_across_filesystems() {
    let profile = FsProfile::from_env();
    let tmp = tempfile::tempdir().expect("creating tempdir failed");
    let many_dir = tmp.path().join("many");
    std::fs::create_dir(&many_dir).expect("creating many dir failed");
    let entry_count = 400usize;
    let mut expected_names = BTreeSet::new();
    for i in 0..entry_count {
        let name = format!("entry-{i:04}.txt");
        std::fs::write(many_dir.join(&name), format!("payload-{i}")).expect("writing entry failed");
        expected_names.insert(OsString::from(name));
    }
    if profile == FsProfile::Fuse {
        // verify kernel enforces FOPEN_NONSEEKABLE (ESPIPE) and DT_UNKNOWN (0) on raw syscalls
        let dir_file = std::fs::File::open(&many_dir).expect("opening many_dir failed");
        // SAFETY: `dir_file` is a valid open directory fd.
        let seek_rc = unsafe { libc::lseek(dir_file.as_raw_fd(), 0, libc::SEEK_SET) };
        assert_eq!(seek_rc, -1, "expected ESPIPE on nonseekable FUSE dir");
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESPIPE)
        );
        let cdir = CString::new(many_dir.as_os_str().as_bytes()).unwrap();
        // SAFETY: `cdir` is NUL-terminated.
        let dirp = unsafe { libc::opendir(cdir.as_ptr()) };
        assert!(!dirp.is_null(), "opendir failed on FUSE dir");
        let mut saw_entry = false;
        loop {
            // SAFETY: `__errno_location` returns a valid pointer to this thread's `errno`.
            let errno_ptr = unsafe { libc::__errno_location() };
            // SAFETY: clearing thread-local errno before readdir per POSIX contract.
            unsafe { *errno_ptr = 0 };
            // SAFETY: `dirp` is a valid open DIR*.
            let ent = unsafe { libc::readdir(dirp) };
            if ent.is_null() {
                // SAFETY: `__errno_location` returns a valid pointer to this thread's `errno`.
                let errno_ptr = unsafe { libc::__errno_location() };
                // SAFETY: reading thread-local errno immediately after readdir returned NULL.
                let err = unsafe { *errno_ptr };
                assert_eq!(
                    err,
                    0,
                    "readdir failed on FUSE dir: {}",
                    std::io::Error::from_raw_os_error(err)
                );
                break;
            }
            // SAFETY: `ent` is non-null and points to a valid `libc::dirent` for this iteration.
            let name_ptr = unsafe { &raw const (*ent).d_name }.cast::<libc::c_char>();
            // SAFETY: `d_name` is a NUL-terminated C string valid until the next `readdir`/`closedir`.
            let name = unsafe { std::ffi::CStr::from_ptr(name_ptr) }.to_bytes();
            // SAFETY: `ent` is non-null and `d_type` is initialized in the `libc::dirent`.
            let d_type = unsafe { (*ent).d_type };
            if name != b"." && name != b".." {
                saw_entry = true;
                assert_eq!(
                    d_type,
                    libc::DT_UNKNOWN,
                    "expected DT_UNKNOWN on FUSE dir entry"
                );
            }
        }
        // SAFETY: `dirp` is non-null and owned here.
        unsafe { libc::closedir(dirp) };
        assert!(saw_entry);
    }
    // open held Dir BEFORE creating additional entries and rename-replacing an existing entry
    let held = common::safedir::Dir::open_root_dir(&many_dir, false, common::Side::Source)
        .await
        .expect("opening held Dir failed");
    let post_open_name = "entry-post-open.txt";
    std::fs::write(many_dir.join(post_open_name), b"after-open").expect("writing post-open failed");
    expected_names.insert(OsString::from(post_open_name));
    // include a non-UTF-8 filename to ensure byte-preserving enumeration on every filesystem
    let non_utf8_name =
        std::os::unix::ffi::OsStringExt::from_vec(vec![b'b', b'y', b't', b'e', 0xff]);
    std::fs::write(many_dir.join(&non_utf8_name), b"raw-bytes").expect("writing non-utf8 failed");
    expected_names.insert(non_utf8_name);
    let replacement_tmp = many_dir.join(".replace-tmp");
    std::fs::write(&replacement_tmp, b"replaced").expect("writing replacement failed");
    std::fs::rename(&replacement_tmp, many_dir.join("entry-0000.txt"))
        .expect("rename replacement failed");
    // repeated full and capped listings must refresh cutoffs and survive nonseekable ESPIPE
    for _ in 0..2 {
        let listed: BTreeSet<OsString> = held
            .read_entries()
            .await
            .expect("read_entries failed")
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert_eq!(
            listed, expected_names,
            "full listing mismatch on {profile:?}"
        );
    }
    assert!(
        held.read_entries_capped(10)
            .await
            .expect("capped over-limit failed")
            .is_none()
    );
    let capped: BTreeSet<OsString> = held
        .read_entries_capped(expected_names.len())
        .await
        .expect("capped exact-limit failed")
        .expect("expected Some for exact cap")
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(capped, expected_names);
    // multi-batch streaming cursor must visit every entry exactly once without duplicates
    let mut cursor = held.entries().await.expect("opening cursor failed");
    let batch_limit = NonZeroUsize::new(32).unwrap();
    let mut cursor_names = Vec::new();
    loop {
        let batch = cursor
            .next_batch(batch_limit)
            .await
            .expect("cursor next_batch failed");
        if batch.is_empty() {
            break;
        }
        cursor_names.extend(batch.into_iter().map(|e| e.name));
    }
    assert_eq!(
        cursor_names.len(),
        expected_names.len(),
        "cursor yielded duplicates or missed entries on {profile:?}"
    );
    let cursor_set: BTreeSet<OsString> = cursor_names.into_iter().collect();
    assert_eq!(cursor_set, expected_names);
    // readable non-searchable (0444) directory must still be listable via /proc/self/fd reopen
    let ro_dir = tmp.path().join("mode-0444");
    std::fs::create_dir(&ro_dir).expect("creating mode-0444 dir failed");
    std::fs::write(ro_dir.join("visible.txt"), b"ok").expect("writing visible.txt failed");
    let ro_held = common::safedir::Dir::open_root_dir(&ro_dir, false, common::Side::Source)
        .await
        .expect("opening 0444 dir failed");
    std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o444))
        .expect("chmod 0444 failed");
    let ro_result = async {
        let first = ro_held.read_entries().await?;
        let second = ro_held.read_entries().await?;
        Ok::<_, std::io::Error>((first, second))
    }
    .await;
    // restore mode before asserting so tempdir cleanup always succeeds
    std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o755))
        .expect("restoring 0755 failed");
    let (first, second) = ro_result.expect("listing 0444 dir failed");
    assert_eq!(first.len(), 1);
    assert_eq!(second.len(), 1);
    assert_eq!(first[0].0, OsString::from("visible.txt"));
    // end-to-end rcp copy + --delete pruning + rrm removal across 400+ files
    let dst = tmp.path().join("dst");
    run_rcp_ok(&[many_dir.to_str().unwrap(), dst.to_str().unwrap()]);
    assert_eq!(
        std::fs::read(dst.join("entry-0000.txt")).unwrap(),
        b"replaced"
    );
    assert_eq!(
        std::fs::read(dst.join(post_open_name)).unwrap(),
        b"after-open"
    );
    // add extra destination-only entries and prune them via --overwrite --delete
    for i in 0..40 {
        std::fs::write(dst.join(format!("stale-{i:02}.txt")), b"prune me")
            .expect("writing stale entry failed");
    }
    run_rcp_ok(&[
        "--overwrite",
        "--delete",
        many_dir.to_str().unwrap(),
        dst.to_str().unwrap(),
    ]);
    let dst_names: BTreeSet<OsString> = std::fs::read_dir(&dst)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(dst_names, expected_names);
    let rm_settings = common::rm::Settings {
        fail_early: true,
        filter: None,
        time_filter: None,
        dry_run: None,
    };
    common::rm::rm(&PROGRESS, &dst, &rm_settings)
        .await
        .expect("rrm failed on 400-file directory");
    assert!(!dst.exists());
}

#[tokio::test]
async fn hard_links_subvolumes_overlayfs_copy_up_and_nfs_silly_rename() {
    let profile = FsProfile::from_env();
    let tmp = tempfile::tempdir().expect("creating tempdir failed");
    // baseline rlink hard-link + --update copy-fallback on every filesystem
    let src = tmp.path().join("link-src");
    let update = tmp.path().join("link-update");
    let dst = tmp.path().join("link-dst");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::create_dir_all(&update).unwrap();
    std::fs::write(src.join("same.txt"), b"unchanged").unwrap();
    std::fs::write(update.join("same.txt"), b"unchanged").unwrap();
    let same_mtime = filetime::FileTime::from_unix_time(1_700_000_500, 0);
    filetime::set_file_mtime(src.join("same.txt"), same_mtime).unwrap();
    filetime::set_file_mtime(update.join("same.txt"), same_mtime).unwrap();
    std::fs::write(src.join("changed.txt"), b"old").unwrap();
    std::fs::write(update.join("changed.txt"), b"updated-content").unwrap();
    let link_settings = common::link::Settings {
        copy_settings: base_copy_settings(),
        update_compare: common::filecmp::MetadataCmpSettings {
            size: true,
            mtime: true,
            ..Default::default()
        },
        update_exclusive: false,
        filter: None,
        dry_run: None,
        preserve: common::preserve::preserve_all(),
    };
    common::link::link(
        &PROGRESS,
        tmp.path(),
        &src,
        &dst,
        &Some(update.clone()),
        &link_settings,
        true,
    )
    .await
    .expect("rlink --update failed");
    assert_eq!(
        std::fs::metadata(src.join("same.txt")).unwrap().ino(),
        std::fs::metadata(dst.join("same.txt")).unwrap().ino(),
        "unchanged file should be hard-linked on {profile:?}"
    );
    assert_eq!(
        std::fs::read(dst.join("changed.txt")).unwrap(),
        b"updated-content"
    );
    assert_ne!(
        std::fs::metadata(src.join("changed.txt")).unwrap().ino(),
        std::fs::metadata(dst.join("changed.txt")).unwrap().ino()
    );
    // Btrfs cross-subvolume boundary (distinct st_dev inside one Btrfs mount)
    if profile == FsProfile::Btrfs {
        let subvol_b = PathBuf::from(
            std::env::var("RCP_TEST_FS_SUBVOL_B")
                .expect("btrfs profile must export RCP_TEST_FS_SUBVOL_B"),
        );
        let dev_a = std::fs::metadata(tmp.path()).unwrap().dev();
        let dev_b = std::fs::metadata(&subvol_b).unwrap().dev();
        assert_ne!(
            dev_a, dev_b,
            "Btrfs subvolumes must have distinct st_dev values"
        );
        let sub_dir = tempfile::tempdir_in(&subvol_b).expect("creating subvol-b tempdir failed");
        let sub_src = tmp.path().join("cross-subvol.bin");
        let payload: Vec<u8> = (0..(1024 * 1024)).map(|i| (i % 251) as u8).collect();
        std::fs::write(&sub_src, &payload).unwrap();
        let sub_dst = sub_dir.path().join("cross-subvol-dst.bin");
        run_rcp_ok(&[
            "--reflink=auto",
            "--preserve-settings=all",
            sub_src.to_str().unwrap(),
            sub_dst.to_str().unwrap(),
        ]);
        assert_eq!(std::fs::read(&sub_dst).unwrap(), payload);
        // rlink must fail cleanly on cross-subvolume hard link (EXDEV)
        let sub_link_dst = sub_dir.path().join("cross-subvol-link.bin");
        let link_err = common::link::link(
            &PROGRESS,
            tmp.path(),
            &sub_src,
            &sub_link_dst,
            &None,
            &link_settings,
            true,
        )
        .await
        .expect_err("cross-subvolume hard link must fail with EXDEV");
        let has_exdev = link_err.source.chain().any(|cause| {
            cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(|io| io.raw_os_error() == Some(libc::EXDEV))
        });
        assert!(
            has_exdev,
            "expected EXDEV on Btrfs cross-subvolume hard link, got: {:#}",
            link_err.source
        );
    }
    // OverlayFS lower-layer copy-up, hard-link, chmod, whiteout, and opaque directory recreation
    if profile == FsProfile::Overlayfs {
        let lower = PathBuf::from(
            std::env::var("RCP_TEST_FS_LOWER_FIXTURE")
                .expect("overlayfs profile must export RCP_TEST_FS_LOWER_FIXTURE"),
        );
        assert!(lower.is_dir(), "missing overlayfs lower fixture");
        // copy from lower layer to upper layer
        let upper_copy = tmp.path().join("from-lower");
        run_rcp_ok(&[
            "--preserve-settings=all",
            lower.to_str().unwrap(),
            upper_copy.to_str().unwrap(),
        ]);
        assert_eq!(
            std::fs::read(upper_copy.join("plain.txt")).unwrap(),
            b"lower-file-content\n"
        );
        assert_eq!(
            std::fs::metadata(upper_copy.join("readonly.txt"))
                .unwrap()
                .mode()
                & 0o777,
            0o444
        );
        assert_eq!(
            std::fs::read_link(upper_copy.join("link.txt")).unwrap(),
            Path::new("plain.txt")
        );
        // rchm on a lower-layer read-only file forces kernel copy-up
        let chmod_settings = common::chmod::Settings {
            mode: common::chmod::ModeProgram {
                file: Some(common::chmod::ModeSpec::Octal(0o644)),
                dir: None,
            },
            owner: common::chmod::OwnerProgram::default(),
            group: common::chmod::OwnerProgram::default(),
            no_setid: false,
            fail_early: true,
            defer_dir_changes: false,
            filter: None,
            time_filter: None,
            dry_run: None,
        };
        common::chmod::chmod(&PROGRESS, &lower.join("readonly.txt"), &chmod_settings)
            .await
            .expect("rchm copy-up on lower-layer file failed");
        assert_eq!(
            std::fs::metadata(lower.join("readonly.txt"))
                .unwrap()
                .mode()
                & 0o777,
            0o644
        );
        // hard-linking a lower-layer file into upper dir triggers copy-up
        let linked_lower = tmp.path().join("linked-lower.txt");
        common::link::link(
            &PROGRESS,
            tmp.path(),
            &lower.join("plain.txt"),
            &linked_lower,
            &None,
            &link_settings,
            true,
        )
        .await
        .expect("rlink copy-up on lower-layer file failed");
        assert_eq!(
            std::fs::read(&linked_lower).unwrap(),
            b"lower-file-content\n"
        );
        // deleting a lower-layer subdir creates kernel whiteouts; recreating it tests opaque dir
        let lower_sub = lower.join("sub");
        let rm_settings = common::rm::Settings {
            fail_early: true,
            filter: None,
            time_filter: None,
            dry_run: None,
        };
        common::rm::rm(&PROGRESS, &lower_sub, &rm_settings)
            .await
            .expect("rrm whiteout removal of lower-layer dir failed");
        assert!(!lower_sub.exists());
        let replacement = tmp.path().join("new-sub");
        std::fs::create_dir(&replacement).unwrap();
        std::fs::write(replacement.join("fresh.txt"), b"opaque").unwrap();
        run_rcp_ok(&[replacement.to_str().unwrap(), lower_sub.to_str().unwrap()]);
        assert!(!lower_sub.join("nested.txt").exists());
        assert_eq!(
            std::fs::read(lower_sub.join("fresh.txt")).unwrap(),
            b"opaque"
        );
    }
    // NFSv3 & NFSv4.2 silly-rename regression: filtered rrm and rcp --delete must close classified
    // handles before unlinkat and leave zero .nfs* artifacts in the backing export directory
    if matches!(profile, FsProfile::Nfs3 | FsProfile::Nfs42) {
        let export_dir = PathBuf::from(
            std::env::var("RCP_TEST_FS_EXPORT_DIR")
                .expect("nfs profile must export RCP_TEST_FS_EXPORT_DIR"),
        );
        let nfs_work = tmp.path().join("nfs-unlink-check");
        std::fs::create_dir(&nfs_work).unwrap();
        for i in 0..350 {
            let name = if i % 50 == 0 {
                format!("keep-{i:04}.txt")
            } else {
                format!("drop-{i:04}.txt")
            };
            std::fs::write(nfs_work.join(name), b"nfs-entry").unwrap();
        }
        let mut filter = common::filter::FilterSettings::new();
        filter.add_exclude("keep-*").unwrap();
        let rm_settings = common::rm::Settings {
            fail_early: true,
            filter: Some(filter),
            time_filter: None,
            dry_run: None,
        };
        common::rm::rm(&PROGRESS, &nfs_work, &rm_settings)
            .await
            .expect("filtered rrm failed on NFS");
        // also test rcp --delete pruning remaining entries
        let empty_src = tmp.path().join("nfs-empty-src");
        std::fs::create_dir(&empty_src).unwrap();
        run_rcp_ok(&[
            "--overwrite",
            "--delete",
            empty_src.to_str().unwrap(),
            nfs_work.to_str().unwrap(),
        ]);
        assert_eq!(std::fs::read_dir(&nfs_work).unwrap().count(), 0);
        // inspect only this test's backing subdir inside the export directory so sibling tests
        // running in parallel under nextest cannot race with our scan
        let tmp_name = tmp
            .path()
            .file_name()
            .expect("tempdir path must have a file name");
        let backing_work = export_dir
            .join("tmp")
            .join(tmp_name)
            .join("nfs-unlink-check");
        assert!(
            backing_work.is_dir(),
            "expected backing NFS export work dir at {}",
            backing_work.display()
        );
        let mut stack = vec![backing_work];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let entry = entry.unwrap();
                let name = entry.file_name();
                let name_str = name.to_string_lossy();
                assert!(
                    !name_str.starts_with(".nfs"),
                    "found lingering NFS silly-rename artifact {} on {profile:?}",
                    entry.path().display()
                );
                if entry.file_type().unwrap().is_dir() {
                    stack.push(entry.path());
                }
            }
        }
    }
}
