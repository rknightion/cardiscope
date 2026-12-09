# Walkthrough audio with Higgsfield

Use Ainsley for continuity across the cardiscope walkthroughs. Generate one continuous narration
and one distinct instrumental bed per video. Save the voice stem, music stem and review mix under
`tools/video/public/audio/higgsfield/`. Use a fresh basename for each new take.

## Higgsfield settings

In the connected Higgsfield app, use Eleven v4 (`elevenlabs_v4`) for narration. The voice is
Ainsley, preset ID `731b4ffe-e95e-59f4-8c00-81608936091f`. The batch sent the same script as
`prompt` and as the single dialogue turn's `text`. It set stability to `0.65` and left
`similarity_boost` at the provider default. Voice direction came from the preset and the spelling
and punctuation in the script. Keep the script in one turn for continuous pacing.

```json
{
  "model": "elevenlabs_v4",
  "prompt": "<voice script>",
  "dialogue": [
    {
      "text": "<same voice script>",
      "voice_type": "preset",
      "voice_id": "731b4ffe-e95e-59f4-8c00-81608936091f"
    }
  ],
  "stability": 0.65
}
```

Use ElevenLabs Music v2.5 (`elevenlabs_music_v2_5`) for music. Set `force_instrumental`
and give the model enough time to cover the narration and its tail. Leave lyrics unset.

```json
{
  "model": "elevenlabs_music_v2_5",
  "prompt": "<music prompt>",
  "duration": 44,
  "force_instrumental": true
}
```

The original run used the Higgsfield connector's `estimate_audio_cost` for each request, submitted
the returned quote references together with `generate_audio_batch`, and collected the completed
audio URLs through `jobs_wait`. Download the audio from those URLs, for example with
`curl -fL -o workbench-voice-original.mp3 "$result_url"`. Use the model catalogue and voice picker
to confirm that the same model and preset are still available when starting a new batch.

## Exact generation prompts

The submitted phonetic spellings were `Cardee-scope` (CAR-dee-scope), `pod U I D`,
`Prom Q L`, `H C L`, `YAM-ul` and `JAY-son`. Listen for the stress on the first syllable of
cardiscope. The original review used local faster-whisper (Systran Small, English) to check the
words in the mixes. Transcription can recover the technical terms while leaving syllable stress
uncertain.

### Workbench

Voice (`docs-workbench`)

```text
Meet the Cardee-scope workbench. Point Grafana Alloy or any Prometheus remote-write sender at Cardee-scope, and your live metrics appear immediately in the Overview: counters, gauges, classic histograms, and native histograms side by side. Open Labels to spot cardinality explosions in seconds. Here, pod U I D carries six hundred and forty distinct values on a single metric. Click any metric for its full history, native histogram buckets, and before-and-after rule charts. Switch to Explore to run Prom Q L directly over local sample history, without ever querying your paid backend.
```

Music (`duration: 44`)

```text
Steady, barely-there ambient electronic underscore for a technical walkthrough. Calm and curious. Soft rounded sub pulse, diffuse warm pad and muted two-note sine motif, lightly evolving; starts immediately and stays consistent. Sparse, restrained, neutral and modern. No voice, no drums, no sharp attacks, no prominent lead, no swells or drops.
```

### Rules and Exports

Voice (`docs-rules-exports`)

```text
In Cardee-scope, one ordered rule set drives every preview number and every exported configuration. Stack drop metric, drop label, and drop series rules from top to bottom. Here, four rules cut active series by over ninety percent, from over two thousand three hundred down to one hundred and fifty-eight. Compare the live cost shape across Grafana Alloy relabelling and Adaptive Metrics before anything hits storage. When you are ready, switch to Output to copy validated Alloy relabel blocks, OpenTelemetry Collector processor YAM-ul, Grafana Cloud Adaptive Metrics JAY-son with expressibility checks, or canonical Terraform H C L ready for a pull request.
```

Music (`duration: 47`)

```text
Warm, quietly propulsive instrumental lo-fi synth underscore for a focused technical walkthrough. Soft mallet notes with a marimba-like timbre and rounded attacks, a tucked-in analog bass and subdued chords. Starts immediately, keeps a steady understated groove. No voice, drums, sharp clicks, prominent leads, swells or drops.
```

### Quickstart and Snapshots

Voice (`docs-quickstart-snapshots`)

```text
Getting started with Cardee-scope takes just seconds. Launch the Docker Compose stack, or run the single static Go binary with zero runtime dependencies. If you do not have Grafana Alloy running yet, click Paste metrics and drop in any Prometheus metrics output for an instant catalogue. When you need to share a review safely without reaching live exporters, download a compressed offline snapshot. Reload it anywhere, preview your rules, and export the final config straight into your metrics pipeline.
```

Music (`duration: 37`)

```text
Welcoming, upbeat acoustic-electronic instrumental underscore for a short technical quickstart. Soft muted nylon-string notes with softened attacks and a light airy synth pulse, sparse bright harmony, subtle forward motion from the first bar. No voices, drums, claps, sharp attacks, prominent lead, swells or drops.
```

## Render stems and mix

The original render used Python 3 and FFmpeg 9.1 with `libmp3lame`. Find the last spoken word
in the voice download. FFmpeg's `silencedetect` marks the start of trailing silence. Leave
roughly 50 ms after that marker to preserve the end of the word, and confirm the cut by ear.
The original voice cuts were `38.450`, `43.459` and `30.350` seconds, in walkthrough order.

```sh
ffmpeg -nostdin -hide_banner -nostats -i "$voice_in" \
  -af silencedetect=n=-42dB:d=0.10 -f null -
```

Run the following from the repository root after setting `voice_in` and `music_in` to the
downloaded file paths. Set `voice_end` to the measured cut point in seconds and `name` to a fresh
basename such as `docs-new-walkthrough`.

Each stem uses two-pass loudness normalisation at −16 LUFS. The music stem includes the fades
and stays at its normalised level for independent use in Remotion. The mix applies a fixed
−19 dB music gain and keeps the full tail.

```sh
python3 - "$voice_in" "$music_in" "$voice_end" "$name" <<'PY'
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

voice_in, music_in, voice_end, name = sys.argv[1:]
end = float(voice_end)
output = Path("tools/video/public/audio/higgsfield")
kinds = ("voice", "music", "mixed")
paths = {kind: output / f"{name}-{kind}.mp3" for kind in kinds}
for path in paths.values():
    if path.exists() or path.is_symlink():
        raise FileExistsError(path)


def ffmpeg(*args):
    result = subprocess.run(
        ["ffmpeg", "-nostdin", "-n", "-hide_banner", "-nostats", *map(str, args)],
        text=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stderr


def normalise(source, dest, prep):
    audio = (
        f"{prep},aformat=sample_rates=48000:channel_layouts=stereo,"
        "loudnorm=I=-16:TP=-1.5:LRA=11"
    )
    log = ffmpeg("-i", source, "-af", f"{audio}:print_format=json", "-f", "null", "-")
    stats, _ = json.JSONDecoder().raw_decode(log[log.rfind("{"):])
    keys = {
        "measured_I": "input_i", "measured_TP": "input_tp",
        "measured_LRA": "input_lra", "measured_thresh": "input_thresh",
        "offset": "target_offset",
    }
    measured = ":".join(f"{key}={stats[value]}" for key, value in keys.items())
    ffmpeg("-v", "error", "-i", source, "-af", f"{audio}:{measured}:linear=true",
           "-ar", 48000, "-c:a", "pcm_f32le", dest)


with TemporaryDirectory() as directory:
    scratch = Path(directory)
    voice, music, mixed = (scratch / f"{kind}.wav" for kind in kinds)
    normalise(voice_in, voice, f"atrim=end={end:.3f}")
    normalise(music_in, music,
              f"atrim=end={end + 1.5:.3f},afade=t=in:st=0:d=0.5:curve=qsin,"
              f"afade=t=out:st={end:.3f}:d=1.5:curve=qsin")
    ffmpeg("-v", "error", "-i", voice, "-i", music,
           "-filter_complex",
           "[1:a]volume=-19dB[bed];[0:a][bed]amix=inputs=2:duration=longest:normalize=0[mix]",
           "-map", "[mix]", "-ar", 48000, "-c:a", "pcm_f32le", mixed)

    for kind, source in zip(kinds, (voice, music, mixed)):
        ffmpeg("-v", "error", "-i", source, "-map_metadata", "-1", "-c:a", "libmp3lame",
               "-ar", 48000, "-ac", 2, "-b:a", "192k", scratch / paths[kind].name)

    output.mkdir(parents=True, exist_ok=True)
    for path in paths.values():
        with path.open("xb") as out, (scratch / path.name).open("rb") as source:
            shutil.copyfileobj(source, out)
PY
```

Use `ffprobe` to check the duration and confirm that each output is a 48 kHz stereo MP3 at 192 kbps.
Use FFmpeg's `loudnorm` report to check that the mix is near −16 LUFS and has headroom. In the
original mixes, integrated loudness was −16.36 to −16.44 LUFS.

```sh
base="tools/video/public/audio/higgsfield/$name"
for kind in voice music mixed; do
  ffprobe -v error -show_entries stream=codec_name,sample_rate,channels,bit_rate:format=duration \
    -of json "$base-$kind.mp3"
done
ffmpeg -nostdin -hide_banner -nostats -i "$base-mixed.mp3" \
  -af loudnorm=print_format=json -f null -
```

## CardiscopeOverview

Use `cardiscope-overview` for this take. The shared Higgsfield settings above apply. The
full voice script went in one Ainsley dialogue turn. The instrumental prompt requested
190 seconds with lyrics unset. The bed covered the take without looping.

FFmpeg detected trailing silence at `167.593379` seconds in the original narration.
The voice cut is `167.643` seconds and the music tail ends at `169.143` seconds.

### Voice

```text
High-cardinality Prometheus metrics can double an observability bill overnight, and you rarely see the damage until the data is already billed. Meet Cardee-scope: a single static Go binary with an embedded web UI and zero runtime dependencies. Getting metrics in takes seconds. Point Grafana Alloy or Prometheus Remote-Write two point zero or one point zero straight at Cardee-scope. No collector handy? Click Paste metrics to drop in any text exposition snapshot, turn on the opt-in allowlisted scraper, or load a compressed offline snapshot file. Incoming streams are catalogued immediately in memory. The Overview shows every metric side by side, including counters, gauges, classic histograms, and native histograms, ranked by active series, share of the workspace, and estimated samples per minute. Open Labels to pinpoint what is driving series growth. Every label is ranked by distinct values, so an ephemeral label like pod U I D with six hundred and forty values stands out immediately, with one-click drop actions. Switch to Rules to stack keep, drop, and relabel rules top to bottom, or preview changes safely with a dry run. Here, four rules cut active series by over ninety-three percent, from two thousand three hundred and sixty-eight down to one hundred and fifty-eight. The Overview updates billable estimates for both Alloy relabelling and Grafana Cloud Adaptive Metrics in real time. Rolling local scratch-disk history lets you inspect native histogram ninety-fifth percentile latency, trace exemplars, and before-and-after rule charts without touching your paid backend. Open Explore to run Prom Q L locally, or point Grafana directly at Cardee-scope's read-only Prometheus A P I to verify dashboards under your rules before shipping them. One rule set drives every export. Copy validated Grafana Alloy relabel blocks, OpenTelemetry Collector filter and transform YAM-ul, Grafana Cloud Adaptive Metrics JAY-son with transparent expressibility checks, canonical Terraform H C L for pull requests, and a Markdown change summary for team review. Cardee-scope stays preview-only by default, with opt-in synchronous forwarding when you want to filter traffic live. Save compressed offline snapshots to review cardinality away from production clusters. Active state lives strictly in bounded memory and local scratch disk, wiped cleanly on restart, keeping Cardee-scope's own logs free of raw label values. Start locally in fifteen seconds with Docker Compose or a single binary. Cardee-scope is open source under Apache two point zero. Grab the binary, stream your metrics, and take control of cardinality before you pay for it.
```

### Music

```text
Bright, upbeat, optimistic modern developer-product launch underscore for a three-minute overview. Crisp major-key plucked synth arpeggios, light bouncy muted guitar harmonics, warm driving bassline, and a soft, clean electronic pulse that feels energising, confident, and joyful from bar one. Gently builds subtle momentum across sections while staying clear, spacious, and unobtrusive under speech. Purely instrumental: no vocals, no harsh snare hits, no loud cymbals, no overwhelming leads or abrupt drops.
```
