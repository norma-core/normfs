use super::golden_test::assert_golden;
use bytes::Bytes;

use super::model_test::ClientRequest as Model;
use super::ClientRequest;
use crate::server::request_test::requests;

const GOLDEN: [(usize, u64); 9] = [
    (0, 0xcbf2_9ce4_8422_2325),
    (4, 0x9e27_f3d3_05a0_53fa),
    (23, 0x60af_392f_b7ee_160a),
    (33, 0x2d3d_f766_d659_019c),
    (142_025, 0x7aca_86e1_3d17_436f),
    (18, 0xbbe1_e3f9_e03d_ff66),
    (238, 0xf57f_f912_599a_627c),
    (6, 0xdef4_22c2_15d2_0ef9),
    (2316, 0xa336_2eb6_de1d_6f82),
];

#[test]
fn test_encodes_as_prost_did_and_decodes_back() {
    let requests = requests();
    assert_eq!(requests.len(), GOLDEN.len());
    for (i, (request, golden)) in requests.iter().zip(GOLDEN).enumerate() {
        let bytes = Bytes::from(request.encode());
        assert_golden(&format!("request {i}"), &bytes, golden);
        assert_eq!(
            &Model::of(&ClientRequest::decode(bytes).unwrap()),
            request,
            "request {i}"
        );
    }
}

#[test]
fn test_negative_enums_go_out_sign_extended() {
    let mut request = requests().swap_remove(6);
    let read = request.read.as_mut().unwrap();
    read.accept_encodings = vec![-1, i32::MIN, i32::MAX];
    read.offset.as_mut().unwrap().r#type = -2;
    let bytes = Bytes::from(request.encode());
    assert_eq!(Model::of(&ClientRequest::decode(bytes).unwrap()), request);
}

#[test]
fn test_packets_are_slices_of_the_frame() {
    let frame = Bytes::from(requests().swap_remove(3).encode());
    let (start, end) = (
        frame.as_ptr() as usize,
        frame.as_ptr() as usize + frame.len(),
    );
    let request = ClientRequest::decode(frame).unwrap();
    let write = request.write.unwrap();
    assert_eq!(write.packets().len(), 3);
    for packet in write.packets().filter(|p| !p.is_empty()) {
        let at = packet.as_ptr() as usize;
        assert!(start <= at && at + packet.len() <= end);
    }
}
