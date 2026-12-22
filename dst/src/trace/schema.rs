use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::builder::{BooleanBuilder, UInt32Builder, UInt64Builder};
use arrow_schema::{DataType, Field};

use super::sample::ProbeSample;

macro_rules! col_dtype {
    (Option $t:ident) => {
        col_dtype!($t)
    };
    (u64) => {
        DataType::UInt64
    };
    (u32) => {
        DataType::UInt32
    };
    (bool) => {
        DataType::Boolean
    };
}

macro_rules! col_builder {
    (Option $t:ident) => {
        col_builder!($t)
    };
    (u64) => {
        UInt64Builder
    };
    (u32) => {
        UInt32Builder
    };
    (bool) => {
        BooleanBuilder
    };
}

macro_rules! col_append {
    ($builder:expr, $val:expr, Option) => {
        $builder.append_option($val)
    };
    ($builder:expr, $val:expr, $other:ident) => {
        $builder.append_value($val)
    };
}

macro_rules! define_sample_columns {
    (
        pre: [ $( $pre_name:ident : $pre_kind:ident $( < $pre_inner:ident > )? ),* $(,)? ],
        recovery: [ $( $r_col:ident : $r_field:ident : $r_kind:ident $( < $r_inner:ident > )? ),* $(,)? ],
        post: [ $( $post_name:ident : $post_kind:ident $( < $post_inner:ident > )? ),* $(,)? ]
    ) => {
        #[derive(Debug, Clone, Copy, Default)]
        pub(super) struct TraceSample {
            pub(super) seed: u64,
            pub(super) elapsed_ms: u64,
            $( pub(super) $pre_name: $pre_kind $( < $pre_inner > )?, )*
            $( pub(super) $post_name: $post_kind $( < $post_inner > )?, )*
        }

        pub(super) struct SampleColumns {
            $( $pre_name: col_builder!($pre_kind $( $pre_inner )?), )*
            $( $r_col: col_builder!($r_kind $( $r_inner )?), )*
            $( $post_name: col_builder!($post_kind $( $post_inner )?), )*
        }

        impl SampleColumns {
            pub(super) fn with_capacity(cap: usize) -> Self {
                Self {
                    $( $pre_name: <col_builder!($pre_kind $( $pre_inner )?)>::with_capacity(cap), )*
                    $( $r_col: <col_builder!($r_kind $( $r_inner )?)>::with_capacity(cap), )*
                    $( $post_name: <col_builder!($post_kind $( $post_inner )?)>::with_capacity(cap), )*
                }
            }

            pub(super) fn append_sample(&mut self, s: &TraceSample, recovery: Option<&ProbeSample>) {
                // Exhaustive destructure guarantees schema parity with TraceSample.
                let TraceSample {
                    seed: _,
                    elapsed_ms: _,
                    $( $pre_name, )*
                    $( $post_name, )*
                } = *s;
                $( col_append!(self.$pre_name, $pre_name, $pre_kind); )*
                if let Some(r) = recovery {
                    $( col_append!(self.$r_col, r.$r_field, $r_kind); )*
                } else {
                    $( self.$r_col.append_null(); )*
                }
                $( col_append!(self.$post_name, $post_name, $post_kind); )*
            }

            pub(super) fn append_nulls(&mut self) {
                $( self.$pre_name.append_null(); )*
                $( self.$r_col.append_null(); )*
                $( self.$post_name.append_null(); )*
            }

            pub(super) fn finish_into(&mut self, cols: &mut Vec<ArrayRef>) {
                $( cols.push(Arc::new(self.$pre_name.finish())); )*
                $( cols.push(Arc::new(self.$r_col.finish())); )*
                $( cols.push(Arc::new(self.$post_name.finish())); )*
            }

            pub(super) fn append_fields(fields: &mut Vec<Field>) {
                $( fields.push(Field::new(stringify!($pre_name), col_dtype!($pre_kind $( $pre_inner )?), true)); )*
                $( fields.push(Field::new(stringify!($r_col), col_dtype!($r_kind $( $r_inner )?), true)); )*
                $( fields.push(Field::new(stringify!($post_name), col_dtype!($post_kind $( $post_inner )?), true)); )*
            }
        }
    };
}

define_sample_columns! {
    pre: [
        in_bytes_total: u64,
        in_pkts_total: u64,
        in_frames_total: u64,
        in_keyframes_total: u64,
        source_bitrate_kbps: u32,
        source_stalled: bool,
        source_stalls_total: u64,
        source_stall_frames_dropped_total: u64,
        source_plis_accepted_total: u64,
        source_plis_cooled_down_total: u64,
        source_plis_ignored_total: u64,
        out_bytes_total: u64,
        out_pkts_total: u64,
        udp_drops_total: u64,
        pacer_drops_total: u64,
        send_errors_total: u64,
        pli_total: u64,
        offers_rejected_total: u64,
        pacer_queued_bytes: u64,
        pacer_queue_len: u32,
        pacer_rate_bps: u64,
        pacer_max_queue: u32,
        pacer_congested: bool,
        host_uplink_cap_bps: Option<u64>,
        host_uplink_queue_us: u32,
        host_uplink_peak_queue_us: u32,
        host_blackout: bool,
        host_wouldblock_bps: u32,
        host_wouldblock_media_drops_total: u64,
        host_wouldblock_ctrl_drops_total: u64,
        net_in_flight_pkts: u32,
        viewers_total: u32,
        viewers_connected: u32,
        viewers_congested: u32,
        viewers_video_active: u32,
        viewers_awaiting_kf: u32,
        viewers_stalled: u32,
        unreaped_dead_handshakes: u32,
        cleanup_ok: bool,
        relay_congested: bool,
        rtt_p50_us: Option<u64>,
        rtt_max_us: Option<u64>,
        rtt_delta_max_us: Option<u64>,
        loss_max_bps: Option<u32>,
    ],
    recovery: [
        recovery_connected: connected: bool,
        recovery_video_active: video_active: bool,
        recovery_stalled: stalled: bool,
        recovery_rtt_us: rtt_us: Option<u64>,
        recovery_min_rtt_us: min_rtt_us: Option<u64>,
        recovery_loss_bps: loss_bps: Option<u32>,
        recovery_frames_decodable_total: frames_decodable: u64,
        recovery_frames_decodable_contiguous_total: frames_decodable_contiguous: u64,
        recovery_frames_expected_total: frames_expected: u64,
        recovery_frames_expected_active_total: frames_expected_active: u64,
        recovery_frames_bitstream_invalid_total: frames_bitstream_invalid: u64,
        recovery_audio_rx_total: audio_rx: u64,
        recovery_max_freeze_ms: max_freeze_ms: u64,
        recovery_freeze_count: freeze_count: u64,
        recovery_e2e_p95_ms: e2e_p95_ms: Option<u64>,
        recovery_e2e_last_ms: e2e_last_ms: Option<u64>,
        recovery_jitter_buf_len: jitter_buf_len: u32,
    ],
    post: [
        all_frames_decodable_total: u64,
        all_frames_decodable_contiguous_total: u64,
        all_frames_expected_total: u64,
        all_frames_expected_active_total: u64,
        all_frames_dropped_late_total: u64,
        all_frames_dropped_incomplete_total: u64,
        all_frames_bitstream_invalid_total: u64,
        all_audio_rx_total: u64,
        all_freeze_count_total: u64,
        all_e2e_p50_ms: Option<u64>,
        all_e2e_p95_ms: Option<u64>,
        all_e2e_max_ms: Option<u64>,
    ]
}
