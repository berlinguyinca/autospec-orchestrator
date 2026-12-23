//! TaskPacket v1 wire-contract conformance (spec sections 78, 79).

use orchestrator_core::{CoreError, ExecutionManifest, TaskPacket, TASK_PACKET_API_VERSION};
use serde_json::{json, Value};

const FIXTURE: &str = include_str!("../../../examples/task-packet-v1.json");
const MANIFEST: &str = include_str!("../../../examples/execution-manifest.yaml");

fn packet(value: Value) -> TaskPacket {
    serde_json::from_value(value).expect("packet parses")
}

#[test]
fn task_packet_v1_identifier_is_frozen() {
    assert_eq!(TASK_PACKET_API_VERSION, "autospec.dev/task-packet/v1");
}

#[test]
fn task_packet_v1_fixture_round_trips_without_field_changes() {
    let wire: Value = serde_json::from_str(FIXTURE).expect("fixture is JSON");
    let packet = packet(wire.clone());

    packet.validate_version().expect("fixture is v1");
    assert_eq!(wire["apiVersion"], TASK_PACKET_API_VERSION);
    assert_eq!(serde_json::to_value(&packet).unwrap(), wire);
}

#[test]
fn task_packet_v1_preserves_semantic_text_byte_for_byte() {
    let text = "  Keep\ttabs,\n newlines, \"quotes\" and non-ASCII: naïve ✓  ";
    let wire = json!({
        "apiVersion": TASK_PACKET_API_VERSION,
        "goal": text,
        "acceptanceCriteria": [text, ""],
    });
    let packet = packet(wire);

    assert_eq!(packet.goal, text);
    assert_eq!(packet.acceptance_criteria, [text, ""]);
    let again: TaskPacket = serde_json::from_slice(&serde_json::to_vec(&packet).unwrap()).unwrap();
    assert_eq!(again.goal, text);
    assert_eq!(again.acceptance_criteria, [text, ""]);
}

#[test]
fn task_packet_v1_omitted_optional_fields_default_and_stay_omitted() {
    let wire = json!({ "goal": "Do the thing." });
    let packet = packet(wire.clone());

    packet
        .validate_version()
        .expect("an unversioned packet is read as v1");
    assert!(packet.api_version.is_none());
    assert!(packet.acceptance_criteria.is_empty());
    assert!(packet.non_goals.is_empty());
    assert!(packet.relevant_context.is_empty());
    assert!(packet.required_tests.is_empty());
    assert!(packet.role_skill.is_none());

    let rendered = serde_json::to_value(&packet).unwrap();
    assert_eq!(rendered["goal"], wire["goal"]);
    assert!(rendered.get("apiVersion").is_none());
    assert!(rendered.get("roleSkill").is_none());
}

#[test]
fn task_packet_v1_rejects_unknown_and_future_versions() {
    for version in [
        "autospec.dev/task-packet/v2",
        "autospec.dev/task-packet/v1beta1",
        "autospec.dev/v1alpha1",
        "v1",
        "",
    ] {
        let packet = packet(json!({ "apiVersion": version, "goal": "Do the thing." }));
        match packet.validate_version() {
            Err(CoreError::UnsupportedTaskPacketVersion(found)) => assert_eq!(found, version),
            other => panic!("{version:?} must be rejected, got {other:?}"),
        }
    }
}

#[test]
fn task_packet_v1_version_is_enforced_when_a_manifest_is_validated() {
    let mut manifest: ExecutionManifest = serde_yaml::from_str(MANIFEST).expect("example manifest");
    manifest.validate().expect("example manifest is valid");

    let packet = manifest.task_packet.as_mut().expect("example has a packet");
    packet.api_version = Some(TASK_PACKET_API_VERSION.to_owned());
    manifest.validate().expect("an explicit v1 packet is valid");

    let packet = manifest.task_packet.as_mut().expect("example has a packet");
    packet.api_version = Some("autospec.dev/task-packet/v2".to_owned());
    assert!(matches!(
        manifest.validate(),
        Err(CoreError::UnsupportedTaskPacketVersion(_))
    ));
}
