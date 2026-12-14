//! Team Demo: a five-shot walkthrough of the running demo in Maple.
//!
//! Each shot shows a FULL Maple screenshot (sidebar included, fitted by
//! width into a near-full-bleed card on the dark frame) — no zoom motion,
//! no selector overlays. Story order follows the incident: traces overview ->
//! healthy trace -> failure -> its logs -> services summary (which loops
//! back to the wide opener). One caption per shot: what to look at, not
//! numbers already printed in the screenshot. Transitions swap content
//! at peak blur (0.5s, text crosses on the same frame); the first shot
//! opens settled and the last fades fully to the background.
//! Rendered at 1920x960, downscaled to 960x480 by
//! `scripts/render-media.sh`. Maple dark theme: background #151311,
//! foreground #F2F0EC, muted foreground #A29E98, border #262421,
//! 12px card radius (at 1920 wide), set in Geist.
use fframes::{
    AudioMap, Color, Duration, FFramesContext, Frame, Overlap, Scene, Scenes, Svgr, Video,
    animation::Easing, include_media_dir,
};

include_media_dir!(pub struct TeamDemoMedia, "media");

pub const WIDTH: usize = 1920;
pub const HEIGHT: usize = 960;
const FADE: f32 = 0.5;

const BG: &str = "#151311";
const CAPTION: &str = "#A29E98";
const INK: &str = "#F2F0EC";
const FONT: &str = "Geist";
const WEIGHT: u16 = 500;

// Card geometry: near full-bleed inset card fitted exactly to the
// screenshot aspect (1856 wide -> 728 high for 1256x493), so the site
// fills the card with no letterbox bands.
const CARD_X: f32 = 32.0;
const CARD_Y: f32 = 104.0;
const CARD_W: f32 = 1856.0;
const CARD_H: f32 = 728.0;

// (file, heading, caption, seconds). The heading names the Maple view;
// the caption tells the viewer
// what to look at in the screenshot; it must not repeat figures the
// screenshot already prints large (durations, counts, error rates).
// Durations are hold (2.2s) + transition (0.5s); last shot hold + 0.42s
// fade to background for the loop seam.
const SHOTS: [(&str, &str, &str, f32); 5] = [
    (
        "team_traces.png",
        "Traces",
        "Start with the red row: one Error among otherwise clean runs.",
        2.7,
    ),
    (
        "team_trace_detail.png",
        "Trace detail",
        "Each step in is a handoff: the task span, then the worker span that ran it.",
        2.7,
    ),
    (
        "team_trace_error.png",
        "Failed trace",
        "Most of the timeline is the wait between attempts — the work itself is two short red bursts.",
        2.7,
    ),
    (
        "team_logs.png",
        "Logs",
        "Same message, same service, sixteen seconds apart — one deliberate failure, reported twice.",
        2.7,
    ),
    (
        "team_services.png",
        "Airflow deployments",
        "team-c's rate is one span in four — read the counts, not the percentage.",
        2.62,
    ),
];

pub struct TeamDemoVideo {
    shots: [Shot; 5],
}

impl TeamDemoVideo {
    pub fn new() -> Self {
        Self {
            shots: [
                Shot { kind: 0 },
                Shot { kind: 1 },
                Shot { kind: 2 },
                Shot { kind: 3 },
                Shot { kind: 4 },
            ],
        }
    }
}

impl std::fmt::Debug for TeamDemoVideo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TeamDemoVideo").finish()
    }
}

impl Video for TeamDemoVideo {
    const FPS: usize = 30;
    const WIDTH: usize = WIDTH;
    const HEIGHT: usize = HEIGHT;
    const BACKGROUND_COLOR: Color = Color::WHITE;

    fn duration(&self) -> Duration<'_> {
        Duration::Auto
    }

    fn audio(&self) -> AudioMap<'_> {
        AudioMap::none()
    }

    fn define_scenes(&self) -> Scenes<'_> {
        Scenes::from(vec![
            &self.shots[0] as &dyn Scene,
            &self.shots[1] as &dyn Scene,
            &self.shots[2] as &dyn Scene,
            &self.shots[3] as &dyn Scene,
            &self.shots[4] as &dyn Scene,
        ])
    }

    fn render_frame<'a>(&'a self, frame: Frame, ctx: &FFramesContext<'a, '_>) -> Svgr<'a> {
        fframes::svgr!(
            <svg xmlns="http://www.w3.org/2000/svg" width={WIDTH} height={HEIGHT} viewBox="0 0 1920 960">
                <rect width="1920" height="960" fill={BG} />
                {ctx.render_scenes(&frame)}
            </svg>
        )
    }
}

#[derive(Debug)]
struct Shot {
    kind: usize,
}

impl Scene for Shot {
    fn name(&self) -> &'static str {
        match self.kind {
            0 => "Traces",
            1 => "TraceDetail",
            2 => "Failure",
            3 => "Logs",
            _ => "Services",
        }
    }

    fn duration(&self) -> Duration<'_> {
        Duration::Seconds(SHOTS[self.kind].3)
    }

    fn overlap(&self) -> Overlap {
        if self.kind == 0 {
            Overlap::None
        } else {
            Overlap::Previous(FADE)
        }
    }

    fn render_frame<'a>(&'a self, frame: Frame, ctx: &FFramesContext<'a, '_>) -> Svgr<'a> {
        let (file, heading, caption, secs) = SHOTS[self.kind];
        let Some(img) = ctx.get_image(file) else {
            return Svgr::empty();
        };
        // Swap-at-peak-blur transitions (0.5s overlap ending at the nominal
        // boundary): the outgoing shot blurs up and fades to 20% opacity,
        // content swaps at the boundary, the incoming shot fades/unblurs
        // in from 20% (ease-out). Text crosses at the boundary — never
        // double-exposed. The first shot starts settled (poster frame);
        // the last fades fully to the background, holding it to the loop
        // point so the seam cuts at black.
        let t = frame.seconds();
        let img_in_raw: f32 = if self.kind == 0 {
            1.0
        } else if t < 0.0 {
            0.0
        } else {
            frame.animate(&fframes::timeline!(
                at 0.0 => FADE, animate 0.2 => 1.0, Easing::EaseOut))
        };
        // Hard source swap at the trough: the incoming image stays hidden
        // until local 0.25s, so no frame ever blends both screenshots.
        // Text follows the undelayed opacity curve (cross centred on the
        // same trough).
        let img_in: f32 = if self.kind > 0 && t < 0.25 { 0.0 } else { img_in_raw };
        let (img_out, blur_out): (f32, f32) = if self.kind >= 4 {
            (
                frame.animate(&fframes::timeline!(
                    at secs + FADE - 0.62 => secs + FADE - 0.20, animate 1.0 => 0.0, Easing::EaseOut)),
                0.0,
            )
        } else if t > secs {
            (0.0, 0.0)
        } else if self.kind == 0 {
            // Shot 0 has no overlap pre-roll, so its outgoing fade must
            // end at the swap frame (incoming local ~0.07s), not at its
            // nominal end — otherwise it is truncated to one frame.
            let out: f32 = if t > secs - 0.43 {
                0.0
            } else {
                frame.animate(&fframes::timeline!(
                    at secs - 0.90 => secs - 0.43, animate 1.0 => 0.2, Easing::EaseIn))
            };
            (out, (14.0 * (1.0 - out) / 0.8).min(14.0).max(0.0))
        } else {
            let out: f32 = frame.animate(&fframes::timeline!(
                at secs - FADE => secs, animate 1.0 => 0.2, Easing::EaseIn));
            // Blur tied to the eased fade progress so opacity and
            // sharpness resolve together.
            (out, (14.0 * (1.0 - out) / 0.8).min(14.0))
        };
        let blur_in: f32 = if self.kind == 0 {
            0.0
        } else {
            (14.0 * (1.0 - (img_in - 0.2) / 0.8)).clamp(0.0, 14.0)
        };
        // Text follows the image fade of the same shot: outgoing text
        // dies as its image blurs out, incoming text rises with its
        // image — the cross sits at the image-swap midpoint on every
        // transition, whatever the scene clock offset.
        let txt_out: f32 = if self.kind >= 4 {
            img_out
        } else {
            ((img_out - 0.2) / 0.8).clamp(0.0, 1.0)
        };
        let txt_in: f32 = if self.kind == 0 {
            1.0
        } else {
            ((img_in_raw - 0.2) / 0.8).clamp(0.0, 1.0)
        };
        let text_op = txt_in * txt_out;
        // Whole screenshot fitted exactly into the card (card height is
        // the screenshot's aspect height at card width).
        let card_h: f32 = CARD_H;
        let card_y = CARD_Y + (CARD_H - card_h) / 2.0;
        let iw = CARD_W;
        let ih = card_h;
        let ix = CARD_X;
        let iy = card_y;

        let blur_amt: f32 = if self.kind >= 4 {
            0.0
        } else if self.kind > 0 && t < FADE {
            blur_in
        } else if t > secs - FADE {
            blur_out
        } else {
            0.0
        };
        let img_filter = if blur_amt > 0.05 {
            "url(#soften)"
        } else {
            "none"
        };

        fframes::svgr!(
            <g font-family={FONT} font-weight={WEIGHT}>
                <defs>
                    <clipPath id="shot-card">
                        <rect x={CARD_X} y={card_y} width={CARD_W} height={card_h} rx="12" />
                    </clipPath>
                    <filter id="soften" x="-5%" y="-5%" width="110%" height="110%">
                        <feGaussianBlur stdDeviation={blur_amt} />
                    </filter>
                </defs>
                <g opacity={img_in * img_out}>
                    <g clip-path="url(#shot-card)" filter={img_filter}>
                        <image href={img.href()} x={ix} y={iy} width={iw} height={ih} preserveAspectRatio="none" />
                    </g>
                    <rect x={CARD_X} y={card_y} width={CARD_W} height={card_h} rx="12" fill="none" stroke="#262421" stroke-width="2" />
                </g>
                <g opacity={text_op}>
                    <text x="32" y="72" font-size="40" fill={INK}>{heading}</text>
                    <text x="32" y="896" font-size="34" fill={CAPTION}>{caption}</text>
                </g>
            </g>
        )
    }
}
