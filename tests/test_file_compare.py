"""The app's short recordings compared with the zipformer on the edge (file_compare.py), no Docker:
words and edits as the phones and the site count them, the report's numbers, and where it goes.
With sherpa-onnx installed (requirements-files.txt), the zipformer itself over generated sound."""

import os
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import file_compare  # noqa: E402

results = []


def check(name, cond, detail=""):
    results.append((name, bool(cond)))
    print(("PASS " if cond else "FAIL ") + name + (f"  [{detail}]" if detail and not cond else ""), flush=True)


def tone(path, seconds):
    subprocess.run(["ffmpeg", "-nostdin", "-v", "error", "-y", "-f", "lavfi", "-i", f"sine=frequency=440:duration={seconds}",
                    "-ar", "44100", path], check=True)


def main():
    # ===== words and edits: as the site's benchmark (server/bench.py) and the phones (Compare.java)
    check("punctuation is dropped, words kept in order",
          file_compare.words("שלום, עולם! מה-נשמע?") == ["שלום", "עולם", "מה", "נשמע"])
    check("an empty text has no words", file_compare.words(" .,; ") == [])
    check("the same words: no edits", file_compare.edits(["a", "b", "c"], ["a", "b", "c"]) == 0)
    check("one substitution, one deletion, one insertion",
          file_compare.edits(["a", "b", "c"], ["a", "x"]) == 2 and file_compare.edits(["a", "b"], ["a", "b", "c"]) == 1)
    check("nothing heard: every word deleted", file_compare.edits(["a", "b", "c"], []) == 3)

    # ===== where the report goes: the server the file came from
    check("the site is the file link's scheme and host",
          file_compare.site_of("https://app.ivrit.ai/media/abc?sig=1") == "https://app.ivrit.ai")

    # ===== the report: numbers only, Turbo's words as the reference
    original = file_compare.zipformer_text, file_compare.recognizer
    file_compare.zipformer_text = lambda sound: "שלום עולם מה"
    file_compare.recognizer = lambda: time.sleep(1)  # a first load, downloading the model
    try:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "a.wav")
            tone(path, 2)
            spec = {"url": "https://app.ivrit.ai/media/x", "model": "ivrit-ai/whisper-large-v3-turbo-ct2", "compare": True}
            body = file_compare.report_body(spec, [{"text": "שלום, עולם."}, {"text": "מה נשמע?"}], path, 3.5,
                                            "azure-3-t4", "Tesla T4", "ivrit 0.2.10")
            check("the report counts Turbo's words, the zipformer's, and the edits",
                  body["words"] == 4 and body["otherWords"] == 3 and body["edits"] == 1, body)
            check("the report carries the sound's length, both runs' times and the edge",
                  abs(body["audioSeconds"] - 2) < 0.05 and body["seconds"] == 3.5 and body["otherSeconds"] >= 0
                  and body["platform"] == "edge" and body["device"] == "azure-3-t4" and body["gpu"] == "Tesla T4", body)
            check("the zipformer's time leaves out loading it", body["otherSeconds"] < 0.5, body)
            check("no words anywhere in the report", not any("שלום" in str(v) for v in body.values()))
            check("a transcript with no words is not compared",
                  file_compare.report_body(spec, [{"text": " ... "}], path, 1, "e", None, "a") is None)
    finally:
        file_compare.zipformer_text, file_compare.recognizer = original

    # ===== the zipformer itself, when installed
    try:
        import sherpa_onnx  # noqa: F401
    except ImportError:
        print("SKIP the zipformer itself: sherpa-onnx is not installed", flush=True)
    else:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "b.wav")
            tone(path, 3)
            text = file_compare.zipformer_text(file_compare.samples(path))
            check("the zipformer runs over a file's sound and returns text", isinstance(text, str), repr(text))

    failed = [name for name, ok in results if not ok]
    print(f"{len(results) - len(failed)}/{len(results)} passed", flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
