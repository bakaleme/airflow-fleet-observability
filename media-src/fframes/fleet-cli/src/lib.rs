//! Fleet Cli: terminal walkthrough of the fleet CLI in three acts —
//! team-b filtered by tag (success), then team-c (a failed run), then all
//! teams with the bare command and no flags.
//!
//! Each act opens with its completed command at a cut to black; output
//! lines then appear instantly every 0.30 s (terminal behaviour, no
//! fades), the fresh prompt last. Acts never overlap. Rendered at
//! 1920x512 / 20 fps, downscaled to 960x256 by `scripts/render-media.sh`.
use fframes::{
    AudioMap, Color, Duration, FFramesContext, Frame, Svgr, Video,
    animation::Easing,
    include_media_dir,
};

include_media_dir!(pub struct FleetCliMedia, "media");

pub const WIDTH: usize = 1920;
pub const HEIGHT: usize = 512;

const PAPER: &str = "#151311";
const MONO: &str = "Geist Mono";

const TERM: &str = "#1A1816";
const TERM_TEXT: &str = "#F2F0EC";
const TERM_GREEN: &str = "#49A866";
const TERM_RED: &str = "#E85D4B";
/// Left edge of all terminal text. Geist Mono's advance is 0.600em for
/// every ASCII glyph (both weights), so at 28px the 102-char output lines
/// are 102 * 0.6 * 28 = 1714px wide, ending at ~1818 — inside the terminal
/// (right edge 1888) with insets balanced against this left inset.
const TEXT_X: f32 = 104.0;

const CMD1: &str = "$ python3 scripts/fleet_status.py --tag team-b";
const CMD2: &str = "$ python3 scripts/fleet_status.py team-c";
const CMD3: &str = "$ python3 scripts/fleet_status.py";
const OUT1: [&str; 6] = [
    "DEPLOYMENT | EXECUTOR       | API                   | STATUS | DAGS | RUNNING | FAILED | LAST ACTIVITY",
    "-----------+----------------+-----------------------+--------+------+---------+--------+--------------",
    "team-b     | CeleryExecutor | http://localhost:8081 | ok     | 2    | 0       | 0      | 26m ago",
    "DEPLOYMENT | data_quality_pipeline | ml_training_pipeline",
    "-----------+-----------------------+---------------------",
    "team-b     | success               | success",
];
const OUT2: [&str; 6] = [
    "DEPLOYMENT | EXECUTOR       | API                   | STATUS | DAGS | RUNNING | FAILED | LAST ACTIVITY",
    "-----------+----------------+-----------------------+--------+------+---------+--------+--------------",
    "team-c     | CeleryExecutor | http://localhost:8082 | ok     | 2    | 0       | 1      | 28s ago",
    "DEPLOYMENT | operator_patterns_showcase | platform_smoke",
    "-----------+----------------------------+---------------",
    "team-c     | success                    | failed",
];
/// Act 3 summary table (all teams, no flags): the verbatim header/separator
/// and team-b/team-c rows from acts 1-2, plus the team-a row. The full
/// unfiltered matrix is 140 chars wide and cannot fit legibly, so only
/// these first lines of the real unfiltered output are shown — disclosed
/// in-scene by the final "(summary only …)" line.
const OUT3: [&str; 6] = [
    OUT1[0],
    OUT1[1],
    "team-a     | LocalExecutor  | http://localhost:8080 | ok     | 2    | 0       | 0      | 8m ago",
    OUT1[2],
    OUT2[2],
    "(summary only — DAG matrix omitted)",
];

pub struct FleetCliVideo;

impl FleetCliVideo {
    pub fn new() -> Self {
        Self
    }
}

impl std::fmt::Debug for FleetCliVideo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FleetCliVideo").finish()
    }
}

/// Split a terminal line into (text, color) segments: green ok/success,
/// red failed, blue URLs, everything else in the default terminal color.
fn segments(line: &str) -> Vec<(String, &'static str)> {
    let mut out: Vec<(String, &'static str)> = Vec::new();
    let mut rest = line;
    while !rest.is_empty() {
        let mut hits: Vec<(usize, usize, &'static str)> = [("success", TERM_GREEN), ("failed", TERM_RED), ("http", TERM_TEXT)]
            .iter()
            .filter_map(|(tok, color)| rest.find(tok).map(|i| (i, tok.len(), *color)))
            .collect();
        if let Some(i) = rest.find(" ok ") {
            hits.push((i + 1, 2, TERM_GREEN));
        }
        // The FAILED count on the team-c summary row is the act-2 story
        // point: colour a "1" there red (only when it is not zero).
        if line.starts_with("team-c") {
            if let Some(pos) = rest.find(" | 1 ") {
                hits.push((pos + 3, 1, TERM_RED));
            }
        }
        let Some((at, len, color)) = hits.iter().min_by_key(|h| h.0).copied() else {
            out.push((rest.to_string(), TERM_TEXT));
            break;
        };
        if at > 0 {
            out.push((rest[..at].to_string(), TERM_TEXT));
        }
        let end = if color == TERM_TEXT {
            rest[at..]
                .find(|c: char| c.is_whitespace())
                .map(|w| at + w)
                .unwrap_or(rest.len())
        } else {
            at + len
        };
        out.push((rest[at..end].to_string(), color));
        rest = &rest[end..];
    }
    out
}

fn line_svg<'a>(segments: Vec<(String, &'static str)>, x: f32, y: f32) -> Svgr<'a> {
    let spans: Vec<Svgr> = segments
        .into_iter()
        .map(|(text, color)| {
            let weight = if color == TERM_RED { "700" } else { "400" };
            fframes::svgr!(<tspan fill={color} font-weight={weight}>{text}</tspan>)
        })
        .collect();
    fframes::svgr!(
        <text x={x} y={y} font-family={MONO} font-size="28" font-weight="400">{spans}</text>
    )
}

fn act_svg<'a>(
    frame: &Frame,
    cmd: &'a str,
    out: &[&str],
    // Extra 18px gap between the two tables (acts 1-2 only; act 3 is a
    // single summary table).
    table_gap: bool,
    start: f32,
    op: f32,
) -> Svgr<'a> {
    // The completed command is on screen for the whole act (no typing:
    // at 20fps a 28ms/char reveal lands 1-2 chars per frame and reads as
    // decoration). Output lines appear instantly every 0.30s from
    // start+0.25s, like a real terminal; the fresh prompt follows.
    let t = frame.seconds();
    let mut parts: Vec<Svgr> = Vec::new();
    parts.push(fframes::svgr!(
        <text x={TEXT_X} y="84" font-family={MONO} font-size="28" font-weight="700">
            <tspan fill={TERM_GREEN}>{"$ "}</tspan>
            <tspan fill="#F2F0EC">{&cmd[2..]}</tspan>
        </text>
    ));
    // 44px line spacing, plus (acts 1-2 only) an 18px gap between tables.
    let line_y = |i: usize| {
        158.0 + i as f32 * 44.0 + if table_gap && i >= 3 { 18.0 } else { 0.0 }
    };
    for (i, raw) in out.iter().enumerate() {
        let y = line_y(i);
        let vis: f32 = if t >= start + 0.25 + i as f32 * 0.3 - 1e-4 { 1.0 } else { 0.0 };
        parts.push(fframes::svgr!(
            <g opacity={vis}>
                {line_svg(segments(raw), TEXT_X, y)}
            </g>
        ));
    }
    // Fresh prompt 44px below the last output line, appearing one stagger
    // step after it. The blink is anchored to the prompt's birth frame
    // (6 frames on / 6 off at 20fps) so it never flickers on arrival.
    let prompt_y = line_y(out.len() - 1) + 44.0;
    let prompt_at = start + 0.25 + out.len() as f32 * 0.3;
    let prompt_op: f32 = if t >= prompt_at - 1e-4 { 1.0 } else { 0.0 };
    let age_frames = ((t - prompt_at) / 0.05 + 1e-4).floor() as i64;
    let blink: f32 = if age_frames >= 0 && age_frames % 12 < 6 { 1.0 } else { 0.12 };
    parts.push(fframes::svgr!(
        <g opacity={prompt_op}>
            <text x={TEXT_X} y={prompt_y} font-family={MONO} font-size="28" font-weight="400" fill={TERM_GREEN}>"$"</text>
            <rect x={TEXT_X + 42.0} y={prompt_y - 20.0} width="14" height="28" fill="#F2F0EC" opacity={blink} />
        </g>
    ));
    fframes::svgr!(<g opacity={op}>{parts}</g>)
}

impl Video for FleetCliVideo {
    const FPS: usize = 20;
    const WIDTH: usize = WIDTH;
    const HEIGHT: usize = HEIGHT;
    const BACKGROUND_COLOR: Color = Color::WHITE;

    fn duration(&self) -> Duration<'_> {
        Duration::Seconds(10.05)
    }

    fn audio(&self) -> AudioMap<'_> {
        AudioMap::none()
    }

    fn render_frame<'a>(&'a self, frame: Frame, _ctx: &FFramesContext<'a, '_>) -> Svgr<'a> {
        // Acts cut in at black and fade out to black (EaseOut completes
        // before the cut, with background frames held); the loop seam
        // fades fully to the background by 9.95s.
        let act1_op: f32 =
            frame.animate(&fframes::timeline!(at 3.00 => 3.30, animate 1.0_f32 => 0.0, Easing::EaseOut));
        let act2_op: f32 = frame.animate(&fframes::timeline!(at 3.35 => 3.40, animate 0.0_f32 => 1.0, Easing::EaseOut))
            * frame.animate(&fframes::timeline!(at 6.45 => 6.70, animate 1.0_f32 => 0.0, Easing::EaseOut));
        let act3_op: f32 = frame.animate(&fframes::timeline!(at 6.75 => 6.80, animate 0.0_f32 => 1.0, Easing::EaseOut))
            * frame.animate(&fframes::timeline!(at 9.50 => 9.95, animate 1.0_f32 => 0.0, Easing::EaseOut));

        let act1 = act_svg(&frame, CMD1, &OUT1, true, 0.0, act1_op);
        let act2 = act_svg(&frame, CMD2, &OUT2, true, 3.40, act2_op);
        let act3 = act_svg(&frame, CMD3, &OUT3, false, 6.80, act3_op);

        fframes::svgr!(
            <svg xmlns="http://www.w3.org/2000/svg" viewBox={format!("0 0 {WIDTH} {HEIGHT}")} width={WIDTH} height={HEIGHT}>
                <rect width={WIDTH} height={HEIGHT} fill={PAPER} />
                <g>
                    <rect x="32" y="24" width="1856" height="464" rx="12" fill={TERM} stroke="#262421" stroke-width="2" />
                    {act1}
                    {act2}
                    {act3}
                </g>
            </svg>
        )
    }
}
