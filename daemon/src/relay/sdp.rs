use str0m::Rtc;
use str0m::format::{Codec, CodecConfig, FormatParams, PayloadParams};
use str0m::media::{Frequency, Mid, Pt};

pub(crate) fn negotiated_param(rtc: &Rtc, mid: Mid) -> Option<PayloadParams> {
    let pt = rtc.media(mid)?.remote_pts().first().copied()?;
    rtc.codec_config()
        .params()
        .iter()
        .find(|p| p.pt() == pt)
        .copied()
}

pub(crate) fn answer_has_active_video(answer_sdp: &str) -> bool {
    answer_sdp.lines().any(|line| {
        let Some(rest) = line.trim().strip_prefix("m=video ") else {
            return false;
        };
        rest.split_whitespace()
            .next()
            .is_some_and(|port| port != "0")
    })
}

/// Workaround for str0m's exact-equality AV1 `level-idx`/`profile`/`tier` matching:
/// registers any AV1 `a=fmtp` parameters advertised by the remote SDP offer so
/// str0m negotiates AV1 regardless of the peer's advertised level-idx.
pub(crate) fn register_offer_av1_formats(cfg: &mut CodecConfig, sdp: &str) {
    let mut av1_pts: Vec<u8> = Vec::new();
    for line in sdp.lines().map(str::trim) {
        let Some(rest) = line.strip_prefix("a=rtpmap:") else {
            continue;
        };
        let Some((pt_str, codec)) = rest.split_once(' ') else {
            continue;
        };
        if codec.to_ascii_lowercase().starts_with("av1/90000")
            && let Ok(pt) = pt_str.parse::<u8>()
            && !av1_pts.contains(&pt)
        {
            av1_pts.push(pt);
        }
    }
    if av1_pts.is_empty() {
        return;
    }

    let mut fmtps: Vec<(Option<u8>, Option<u8>, Option<u8>)> = Vec::new();
    for line in sdp.lines().map(str::trim) {
        let Some(rest) = line.strip_prefix("a=fmtp:") else {
            continue;
        };
        let Some((pt_str, params)) = rest.split_once(' ') else {
            continue;
        };
        let Ok(pt) = pt_str.parse::<u8>() else {
            continue;
        };
        if !av1_pts.contains(&pt) {
            continue;
        }
        let (mut profile, mut level_idx, mut tier) = (None, None, None);
        for kv in params.split(';') {
            let Some((k, v)) = kv.trim().split_once('=') else {
                continue;
            };
            match k.trim().to_ascii_lowercase().as_str() {
                "profile" => profile = v.trim().parse::<u8>().ok(),
                "level-idx" => level_idx = v.trim().parse::<u8>().ok(),
                "tier" => tier = v.trim().parse::<u8>().ok(),
                _ => {}
            }
        }
        fmtps.push((profile, level_idx, tier));
    }

    for (profile, level_idx, tier) in fmtps {
        let norm = (
            profile.unwrap_or(0),
            level_idx.unwrap_or(5),
            tier.unwrap_or(0),
        );
        let already_exists = cfg.params().iter().any(|p| {
            let s = p.spec();
            s.codec == Codec::Av1
                && (
                    s.format.profile.unwrap_or(0),
                    s.format.level_idx.unwrap_or(5),
                    s.format.tier.unwrap_or(0),
                ) == norm
        });
        if already_exists {
            continue;
        }

        let Some(pt) = next_free_pt(cfg) else {
            break;
        };
        let rtx_pt = next_free_pt_excluding(cfg, pt);
        cfg.add_config(
            pt,
            rtx_pt,
            Codec::Av1,
            Frequency::NINETY_KHZ,
            None,
            FormatParams {
                profile,
                level_idx,
                tier,
                ..Default::default()
            },
        );
    }
}

fn is_pt_used(cfg: &CodecConfig, candidate: u8) -> bool {
    let pt = Pt::new_with_value(candidate);
    cfg.params()
        .iter()
        .any(|p| p.pt() == pt || p.resend() == Some(pt) || p.red() == Some(pt))
}

fn next_free_pt(cfg: &CodecConfig) -> Option<Pt> {
    (35..=63)
        .chain(80..=127)
        .find(|&n| !is_pt_used(cfg, n))
        .map(Pt::new_with_value)
}

fn next_free_pt_excluding(cfg: &CodecConfig, exclude: Pt) -> Option<Pt> {
    (35..=63)
        .chain(80..=127)
        .find(|&n| n != *exclude && !is_pt_used(cfg, n))
        .map(Pt::new_with_value)
}
