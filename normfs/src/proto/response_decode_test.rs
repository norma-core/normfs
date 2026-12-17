use bytes::Bytes;

use super::golden_test::assert_golden;
use super::model_test::{ServerResponse as Model, WriteResponse};
use super::{read_response, DecodeError, ServerResponse};
use crate::server::response_test::responses;

fn decode(bytes: &[u8]) -> Result<Model, DecodeError> {
    ServerResponse::decode(Bytes::copy_from_slice(bytes)).map(|response| Model::of(&response))
}

const GOLDEN: [(usize, u64); 8] = [
    (0, 0xcbf2_9ce4_8422_2325),
    (40, 0x64e5_ceaf_6cc3_902d),
    (27, 0x8eaa_63da_fc65_1fa3),
    (2, 0x086f_b407_b51f_68cf),
    (4027, 0x6efc_f6bc_48bd_8192),
    (70_028, 0xe68b_1bed_d06a_f6b3),
    (4, 0x9c62_856d_f654_264f),
    (37, 0xbd22_04c4_be08_f489),
];

#[test]
fn test_decodes_what_the_encoder_writes() {
    let responses = responses();
    assert_eq!(responses.len(), GOLDEN.len());
    for (i, (response, golden)) in responses.iter().zip(GOLDEN).enumerate() {
        let bytes = response.encode();
        assert_golden(&format!("response {i}"), &bytes, golden);
        assert_eq!(&decode(&bytes).unwrap(), response, "response {i}");
    }
}

#[test]
fn setup_preserves_identity_and_reports_unknown_listener_states_as_unspecified() {
    let peer = [0x91; 48];
    let setup = super::Response::Setup {
        version: 1,
        instance_id_bytes: &[],
        instance_id: "",
        mesh_peer_id: &peer,
        mesh_status: super::MeshStatus::Enabled,
        mesh_invite: "",
    };
    let mut bytes = vec![0x0a, 52, 0x08, 1, 0x22, 48];
    bytes.extend_from_slice(&peer);
    assert_eq!(
        decode(&bytes).unwrap().setup.unwrap().mesh_status,
        super::MeshStatus::Unspecified
    );
    bytes[1] += 2;
    bytes.extend_from_slice(&[0x28, 2]);
    assert_eq!(setup.encode().unwrap(), bytes);
    let response = decode(&bytes).unwrap().setup.unwrap();
    assert_eq!(response.mesh_peer_id, &peer[..]);
    assert_eq!(response.mesh_status, super::MeshStatus::Enabled);
    *bytes.last_mut().unwrap() = 77;
    assert_eq!(
        decode(&bytes).unwrap().setup.unwrap().mesh_status,
        super::MeshStatus::Unspecified
    );
    bytes[1] -= 1;
    bytes.pop();
    assert_eq!(decode(&bytes), Err(DecodeError::Truncated));
}

#[test]
fn test_ids_past_the_first_buffer_are_all_read() {
    let response = Model {
        write: Some(WriteResponse {
            write_id: 1,
            result: 0,
            ids: (0..1000u32)
                .map(|n| n.to_le_bytes().to_vec().into())
                .collect(),
        }),
        ..Default::default()
    };
    assert_eq!(decode(&response.encode()).unwrap(), response);
}

#[test]
fn test_unknown_fields_are_skipped() {
    for response in responses() {
        let mut bytes = response.encode();
        // field 99 varint, field 98 fixed64, field 97 bytes, field 96 fixed32
        bytes.extend_from_slice(&[0x98, 0x06, 0x96, 0x01]);
        bytes.extend_from_slice(&[0x91, 0x06, 1, 2, 3, 4, 5, 6, 7, 8]);
        bytes.extend_from_slice(&[0x8a, 0x06, 2, 0xaa, 0xbb]);
        bytes.extend_from_slice(&[0x85, 0x06, 1, 2, 3, 4]);
        assert_eq!(decode(&bytes).unwrap(), response);
    }
}

#[test]
fn test_rejects_malformed_responses() {
    let full = responses().swap_remove(7).encode();
    assert_eq!(decode(&full[..full.len() - 1]), Err(DecodeError::Truncated));
    assert_eq!(decode(&[0x00, 0x00]), Err(DecodeError::BadFieldNum));
    // an instance id that is not UTF-8
    assert_eq!(
        decode(&[0x0a, 0x03, 0x1a, 0x01, 0xff]),
        Err(DecodeError::InvalidUtf8)
    );
    // a write whose second id runs past the message
    assert_eq!(
        decode(&[0x52, 0x05, 0x52, 0x00, 0x52, 0x03, 0x0a]),
        Err(DecodeError::Truncated)
    );
}

#[test]
fn test_repeated_message_fields_are_refused() {
    // protobuf would merge each pair; the readers keep only the last.
    // two setups
    assert_eq!(
        decode(&[0x0a, 0x00, 0x0a, 0x00]),
        Err(DecodeError::Repeated)
    );
    // a ping with two requests
    assert_eq!(
        decode(&[0x12, 0x04, 0x22, 0x00, 0x22, 0x00]),
        Err(DecodeError::Repeated)
    );
    // a read with two ids
    assert_eq!(
        decode(&[0x5a, 0x04, 0x52, 0x00, 0x52, 0x00]),
        Err(DecodeError::Repeated)
    );
    // two ids in a write are its repeated field
    let two = decode(&[0x52, 0x04, 0x52, 0x00, 0x52, 0x00]).unwrap();
    assert_eq!(two.write.unwrap().ids, [Bytes::new(), Bytes::new()]);
}

#[test]
fn test_an_enum_the_schema_does_not_name_reads_as_sent_and_as_the_default() {
    // read { result: -1 }, sign-extended to ten bytes as protobuf writes an int32
    let bytes = [
        0x5a, 0x0b, 0x10, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
    ];
    let response = ServerResponse::decode(Bytes::copy_from_slice(&bytes)).unwrap();
    let read = response.read().unwrap();
    assert_eq!(read.result_value(), -1);
    assert_eq!(read.result(), read_response::Result::RrStart);
}

#[test]
fn test_entry_data_is_a_slice_of_the_response() {
    let bytes = Bytes::from(responses().swap_remove(5).encode());
    let (start, end) = (
        bytes.as_ptr() as usize,
        bytes.as_ptr() as usize + bytes.len(),
    );
    let response = ServerResponse::decode(bytes).unwrap();
    let data = response.read().unwrap().data();
    assert_eq!(data.len(), 70_000);
    assert!(start <= data.as_ptr() as usize && data.as_ptr() as usize + data.len() <= end);
}
