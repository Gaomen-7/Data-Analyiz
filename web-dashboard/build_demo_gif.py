r"""将 capture_t11_demo.cjs 采集的帧序列合成为 60 秒离线演示 GIF（docs/assets/demo_60s.gif）。

用法（仓库根目录）：
    .\.venv\Scripts\python.exe web-dashboard\build_demo_gif.py
    # 可选：--frames-dir %TEMP%\t11-demo-frames --out docs\assets\demo_60s.gif --width 1152 --colors 128

要点：
  - 每帧显示时长 = 相邻帧真实采集时间差（ms），保证 GIF 总时长约 60s 且动作节奏与真实操作一致；
  - 统一缩放至 1152×720（16:10），逐帧自适应调色板 + 抖动，尽量控制体积（目标 < 10 MB）。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from PIL import Image, ImageSequence, ImageStat  # type: ignore

_REPO_ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--frames-dir", default=str(Path(os.environ.get("TEMP", "/tmp")) / "t11-demo-frames"))
    parser.add_argument("--out", default=str(_REPO_ROOT / "docs" / "assets" / "demo_60s.gif"))
    parser.add_argument("--width", type=int, default=1152)
    parser.add_argument("--colors", type=int, default=128)
    parser.add_argument("--max-bytes", type=int, default=10 * 1024 * 1024)
    args = parser.parse_args()

    frames_dir = Path(args.frames_dir)
    meta = json.loads((frames_dir / "meta.json").read_text(encoding="utf-8"))
    frames = meta["frames"]
    if not frames:
        print("no frames", file=sys.stderr)
        return 1

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    height = round(args.width * meta["viewport"]["height"] / meta["viewport"]["width"])

    # 去掉首屏渲染前的纯白空白帧（页面加载阶段），把这段时间并入首个可见帧，保持 GIF 总时长约 60s
    def _is_blank(rel: str) -> bool:
        with Image.open(frames_dir / rel) as probe:
            stat = ImageStat.Stat(probe.convert("L").resize((64, 40)))
            # 纯白空白帧，或首屏淡入中的过渡帧（整体偏亮且对比度明显低于稳定态）
            return stat.stddev[0] < 3.0 or stat.mean[0] > 228.0

    lead = 0
    while lead < len(frames) - 1 and _is_blank(frames[lead]["file"]):
        lead += 1
    lead_ms = int(frames[lead]["t_ms"]) if lead else 0
    frames = frames[lead:]

    images = []
    durations = []
    for i, fr in enumerate(frames):
        img = Image.open(frames_dir / fr["file"]).convert("RGB")
        if img.size[0] != args.width or img.size[1] != height:
            img = img.resize((args.width, height), Image.Resampling.LANCZOS)
        img = img.quantize(colors=args.colors, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.FLOYDSTEINBERG)
        images.append(img)
        if i + 1 < len(frames):
            dur = int(frames[i + 1]["t_ms"] - fr["t_ms"])
        else:
            dur = int(meta.get("duration_ms", fr["t_ms"] + 700) - fr["t_ms"])
        if i == 0:
            dur += lead_ms
        durations.append(max(220, min(2000, dur)))

    total_dur = sum(durations)
    # 首帧作为 palette 基准保存整段动画
    images[0].save(out_path, save_all=True, append_images=images[1:], duration=durations, loop=0, optimize=True, disposal=2)
    size = out_path.stat().st_size

    # 二次压缩：体积超限时降低宽度/色彩重试
    attempt = 0
    while size > args.max_bytes and args.colors > 48 and attempt < 3:
        attempt += 1
        args.colors = max(48, args.colors // 2)
        args.width = int(args.width * 0.85)
        height = round(args.width * meta["viewport"]["height"] / meta["viewport"]["width"])
        images = []
        for fr in frames:
            img = Image.open(frames_dir / fr["file"]).convert("RGB").resize((args.width, height), Image.Resampling.LANCZOS)
            images.append(img.quantize(colors=args.colors, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.FLOYDSTEINBERG))
        images[0].save(out_path, save_all=True, append_images=images[1:], duration=durations, loop=0, optimize=True, disposal=2)
        size = out_path.stat().st_size

    with Image.open(out_path) as gif:
        gif_frames = sum(1 for _ in ImageSequence.Iterator(gif))
        gif_size = gif.size
    print(json.dumps({
        "out": str(out_path),
        "bytes": size,
        "mb": round(size / 1024 / 1024, 2),
        "width": gif_size[0],
        "height": gif_size[1],
        "frames": gif_frames,
        "dropped_leading_blank_frames": lead,
        "colors": args.colors,
        "sum_durations_ms": total_dur,
        "duration_sec": round(total_dur / 1000.0, 2),
        "capture_duration_ms": meta.get("duration_ms"),
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())