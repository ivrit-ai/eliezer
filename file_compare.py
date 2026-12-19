"""The app's short recordings, transcribed by the zipformer too, on the edge that ran them.

The app's server marks a file's task "compare" when the recording is short enough and in
Hebrew (its admins set how short: server/compare.py there). The edge fetches the file
once, and Turbo transcribes it from there; after handing back Turbo's segments, the edge
runs the zipformer the phones carry over the same sound, on the CPU, as the phones run
it, and reports to the server the file came from how far apart the two are (POST
/compare): numbers only, never the words, and no one in them.
"""

import re
import subprocess
import time
import urllib.parse

import requests

# The phones' zipformer (ivrit-app scripts/fetch-model.sh), at the same revision.
MODEL = "ivrit-ai/zipformer2-66m-streaming-he"
REVISION = "3d01a65d00e45cbb238996795be87e8e800a3226"
FILES = ("encoder.int8.onnx", "decoder.int8.onnx", "joiner.int8.onnx", "tokens.txt")
RATE = 16000
THREADS = 2
# The phones pad the tail with this much silence before finishing (LocalTranscribeWorker.zipformer).
TAIL_SECONDS = 1.5
FETCH_TIMEOUT = 60

_recognizer = None


def recognizer():
    """The zipformer, loaded once per process (only the file task's thread runs it), configured
    as the phones' (LocalModel.recognizer): greedy search, no endpointing (a whole file)."""
    global _recognizer
    if _recognizer is None:
        import sherpa_onnx
        from huggingface_hub import hf_hub_download
        paths = [hf_hub_download(MODEL, f"sherpa-onnx/{name}", revision=REVISION) for name in FILES]
        _recognizer = sherpa_onnx.OnlineRecognizer.from_transducer(
            tokens=paths[3], encoder=paths[0], decoder=paths[1], joiner=paths[2],
            num_threads=THREADS, sample_rate=RATE, feature_dim=80, decoding_method="greedy_search",
            enable_endpoint_detection=False, provider="cpu", model_type="zipformer2")
    return _recognizer


def samples(path):
    """The file's sound as 16 kHz mono float32."""
    import numpy as np
    raw = subprocess.run(["ffmpeg", "-nostdin", "-v", "error", "-i", path, "-ac", "1", "-ar", str(RATE), "-f", "f32le", "-"],
                         capture_output=True, check=True, timeout=120).stdout
    return np.frombuffer(raw, dtype=np.float32)


def zipformer_text(sound):
    import numpy as np
    model = recognizer()
    stream = model.create_stream()
    stream.accept_waveform(RATE, sound)
    stream.accept_waveform(RATE, np.zeros(int(RATE * TAIL_SECONDS), dtype=np.float32))
    stream.input_finished()
    while model.is_ready(stream):
        model.decode_stream(stream)
    return model.get_result(stream)


def words(text):
    """Words to compare, as the site's benchmark has them (ivrit-app server/bench.py): punctuation dropped."""
    return re.sub(r"[^\w\s]", " ", text).split()


def edits(reference, hypothesis):
    """Word-level edit distance: substitutions, deletions and insertions, each one."""
    previous = list(range(len(hypothesis) + 1))
    for i in range(1, len(reference) + 1):
        current = [i] + [0] * len(hypothesis)
        for j in range(1, len(hypothesis) + 1):
            same = 0 if reference[i - 1] == hypothesis[j - 1] else 1
            current[j] = min(previous[j] + 1, current[j - 1] + 1, previous[j - 1] + same)
        previous = current
    return previous[-1]


def gpu_name():
    """The GPU Turbo ran on, for the report; None where there is none, or no torch to ask."""
    try:
        import torch
    except ImportError:
        return None
    return torch.cuda.get_device_name(0) if torch.cuda.is_available() else None


def fetch(url, path):
    """The task's file, from the app's server (a signed link, as Turbo had it)."""
    with requests.get(url, stream=True, timeout=FETCH_TIMEOUT) as response:
        response.raise_for_status()
        with open(path, "wb") as out:
            for chunk in response.iter_content(1 << 16):
                out.write(chunk)


def site_of(url):
    """The server a task's file came from: its link's scheme and host."""
    parts = urllib.parse.urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}"


def report_body(spec, segments, path, seconds, device, gpu, app):
    """The report on a file Turbo transcribed in `seconds`: the zipformer run over the same sound,
    or None when there is nothing to compare."""
    reference = words(" ".join(s.get("text") or "" for s in segments))
    if not reference:
        return None
    sound = samples(path)
    # Loaded (and, the first time, downloaded) before the clock starts: its time is the run's.
    recognizer()
    started = time.time()
    other = words(zipformer_text(sound))
    other_seconds = time.time() - started
    return {
        "platform": "edge", "app": app, "device": device, "soc": None,
        "model": spec["model"], "processor": "gpu", "gpu": gpu, "beams": None,
        "otherModel": MODEL, "audioSeconds": round(len(sound) / RATE, 3),
        "seconds": round(seconds, 3), "otherSeconds": round(other_seconds, 3),
        "words": len(reference), "otherWords": len(other), "edits": edits(reference, other),
    }


def send(spec, body):
    response = requests.post(f"{site_of(spec['url'])}/compare", json=body, timeout=10)
    response.raise_for_status()
