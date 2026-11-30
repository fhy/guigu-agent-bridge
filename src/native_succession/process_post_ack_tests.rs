use super::cross_tests::config;
use super::tests::{fixture, owner, post_ack_identity, stat};
use super::*;
use std::os::unix::fs::symlink;

#[test]
fn r141_g10a_same_boot_child() {
    let proc = fixture();
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let path = root.path().join("config.toml");
    let child = proc.path().join("20");
    let parked = proc.path().join("parked");
    fs::rename(&child, &parked).unwrap();
    let old = owner();
    let identity = post_ack_identity(&old);
    let mut proof = capture_at(proc.path(), &old, &cfg, &path).unwrap();
    proof.bind_post_ack_at(&identity, proc.path()).unwrap();
    proof.revalidate_at(proc.path(), &cfg, &path).unwrap();
    assert_eq!(proof.post_ack.as_ref(), Some(&identity));

    let mut rejected = identity.clone();
    rejected.delivery_id = "replacement".into();
    fs::rename(&parked, &child).unwrap();
    for start in [110, 111] {
        fs::write(child.join("stat"), stat(start)).unwrap();
        assert_refusal(
            proof.revalidate_at(proc.path(), &cfg, &path),
            "post-ack-child-present",
        );
        assert_refusal(
            proof.bind_post_ack_at(&rejected, proc.path()),
            "post-ack-child-present",
        );
        assert_eq!(proof.post_ack.as_ref(), Some(&identity));
    }
    fs::rename(&child, &parked).unwrap();
    symlink(&parked, &child).unwrap();
    assert_refusal(
        proof.bind_post_ack_at(&rejected, proc.path()),
        "post-ack-child-present",
    );
    assert_eq!(proof.post_ack.as_ref(), Some(&identity));
}

#[test]
fn r141_g10a_identity_binding() {
    let proc = fixture();
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let path = root.path().join("config.toml");
    fs::rename(proc.path().join("20"), proc.path().join("parked")).unwrap();
    let old = owner();
    let identity = post_ack_identity(&old);
    let proof = capture_at(proc.path(), &old, &cfg, &path).unwrap();
    for case in 0..6 {
        let mut candidate = identity.clone();
        let mut unbound = proof.clone();
        let reason = match case {
            0 => {
                candidate.runtime_instance = "other".into();
                "post-ack-binding-owner"
            }
            1 => {
                candidate.runtime_generation += 1;
                "post-ack-binding-owner"
            }
            2 => {
                candidate.boot_id = "22222222-2222-4222-8222-222222222222".into();
                "post-ack-binding-owner"
            }
            3 => {
                candidate.child_pid = 0;
                "post-ack-binding-child"
            }
            4 => {
                candidate.child_starttime = 0;
                "post-ack-binding-child"
            }
            _ => {
                unbound.boot = None;
                "post-ack-binding-boot"
            }
        };
        assert_refusal(unbound.bind_post_ack_at(&candidate, proc.path()), reason);
        assert!(unbound.post_ack.is_none());
    }
    let mut bound = proof;
    bound.bind_post_ack_at(&identity, proc.path()).unwrap();
    bound.revalidate_at(proc.path(), &cfg, &path).unwrap();
    bound.post_ack.as_mut().unwrap().child_starttime = 0;
    assert_refusal(
        bound.revalidate_at(proc.path(), &cfg, &path),
        "post-ack-binding-child",
    );
}

#[test]
fn r141_g10a_cross_boot_child() {
    let proc = fixture();
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let path = root.path().join("config.toml");
    let boot_path = proc.path().join("sys/kernel/random/boot_id");
    fs::write(&boot_path, "22222222-2222-4222-8222-222222222222").unwrap();
    let old = owner();
    let identity = post_ack_identity(&old);
    let mut proof = capture_at(proc.path(), &old, &cfg, &path).unwrap();
    assert!(proc.path().join("20").is_dir());
    proof.bind_post_ack_at(&identity, proc.path()).unwrap();
    proof.revalidate_at(proc.path(), &cfg, &path).unwrap();
    assert_eq!(proof.post_ack.as_ref(), Some(&identity));

    let environment = proc.path().join("20/environ");
    fs::write(&environment, b"MATRIX_DEVICE_ID=DEVICE\0").unwrap();
    assert_refusal(
        proof.revalidate_at(proc.path(), &cfg, &path),
        "preexisting-resource-competitor",
    );
    fs::write(&environment, b"USER=fixture\0").unwrap();
    proof.revalidate_at(proc.path(), &cfg, &path).unwrap();
    fs::write(&boot_path, "invalid").unwrap();
    assert_refusal(
        proof.revalidate_at(proc.path(), &cfg, &path),
        "boot-malformed",
    );
}

fn assert_refusal(result: Result<()>, expected: &str) {
    let error = result.unwrap_err();
    assert!(
        matches!(&error, sqlx::Error::Protocol(reason)
            if reason == &format!("native-succession/{expected}")),
        "{error}"
    );
}
